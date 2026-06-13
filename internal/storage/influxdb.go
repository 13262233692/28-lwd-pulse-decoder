package storage

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/oilfield/lwd-pulse-decoder/internal/model"
	"github.com/oilfield/lwd-pulse-decoder/pkg/config"
)

type InfluxDBWriter struct {
	cfg        *config.Config
	httpClient *http.Client
	writeURL   string
}

func NewInfluxDBWriter(cfg *config.Config) (*InfluxDBWriter, error) {
	u, err := url.Parse(cfg.Storage.InfluxDB.Addr)
	if err != nil {
		return nil, fmt.Errorf("invalid influxdb address: %w", err)
	}
	u.Path = fmt.Sprintf("/api/v2/write")
	q := u.Query()
	q.Set("org", cfg.Storage.InfluxDB.Org)
	q.Set("bucket", cfg.Storage.InfluxDB.Bucket)
	q.Set("precision", "ns")
	u.RawQuery = q.Encode()

	return &InfluxDBWriter{
		cfg:      cfg,
		writeURL: u.String(),
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        10,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}, nil
}

func (w *InfluxDBWriter) Write(points []model.TimeSeriesPoint) error {
	if len(points) == 0 {
		return nil
	}
	line := buildLineProtocol(points)
	var body bytes.Buffer
	gz := gzip.NewWriter(&body)
	if _, err := gz.Write([]byte(line)); err != nil {
		return fmt.Errorf("gzip write: %w", err)
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("gzip close: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "POST", w.writeURL, &body)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	req.Header.Set("Content-Encoding", "gzip")
	if w.cfg.Storage.InfluxDB.Token != "" {
		req.Header.Set("Authorization", "Token "+w.cfg.Storage.InfluxDB.Token)
	}

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("http do: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	respBody, _ := io.ReadAll(resp.Body)
	return fmt.Errorf("influxdb write failed: status=%d body=%s", resp.StatusCode, string(respBody))
}

func (w *InfluxDBWriter) Close() error {
	w.httpClient.CloseIdleConnections()
	return nil
}

func buildLineProtocol(points []model.TimeSeriesPoint) string {
	var sb strings.Builder
	for i, p := range points {
		sb.WriteString(escapeMeasurement(p.Measurement))
		tagKeys := make([]string, 0, len(p.Tags))
		for k := range p.Tags {
			tagKeys = append(tagKeys, k)
		}
		for _, k := range tagKeys {
			sb.WriteByte(',')
			sb.WriteString(escapeTag(k))
			sb.WriteByte('=')
			sb.WriteString(escapeTag(p.Tags[k]))
		}
		sb.WriteByte(' ')
		first := true
		fieldKeys := make([]string, 0, len(p.Fields))
		for k := range p.Fields {
			fieldKeys = append(fieldKeys, k)
		}
		for _, k := range fieldKeys {
			if !first {
				sb.WriteByte(',')
			}
			first = false
			sb.WriteString(escapeTag(k))
			sb.WriteByte('=')
			sb.WriteString(formatFieldValue(p.Fields[k]))
		}
		sb.WriteByte(' ')
		sb.WriteString(strconv.FormatInt(p.Timestamp.UnixNano(), 10))
		if i < len(points)-1 {
			sb.WriteByte('\n')
		}
	}
	return sb.String()
}

func escapeMeasurement(s string) string {
	return strings.NewReplacer(",", "\\,", " ", "\\ ").Replace(s)
}

func escapeTag(s string) string {
	return strings.NewReplacer(",", "\\,", " ", "\\ ", "=", "\\=").Replace(s)
}

func formatFieldValue(v interface{}) string {
	switch val := v.(type) {
	case string:
		return `"` + strings.ReplaceAll(val, `"`, `\"`) + `"`
	case int:
		return strconv.FormatInt(int64(val), 10) + "i"
	case int8:
		return strconv.FormatInt(int64(val), 10) + "i"
	case int16:
		return strconv.FormatInt(int64(val), 10) + "i"
	case int32:
		return strconv.FormatInt(int64(val), 10) + "i"
	case int64:
		return strconv.FormatInt(val, 10) + "i"
	case uint:
		return strconv.FormatUint(uint64(val), 10) + "u"
	case uint8:
		return strconv.FormatUint(uint64(val), 10) + "u"
	case uint16:
		return strconv.FormatUint(uint64(val), 10) + "u"
	case uint32:
		return strconv.FormatUint(uint64(val), 10) + "u"
	case uint64:
		return strconv.FormatUint(val, 10) + "u"
	case float32:
		return strconv.FormatFloat(float64(val), 'f', -1, 64)
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	case bool:
		if val {
			return "true"
		}
		return "false"
	default:
		return `"` + fmt.Sprintf("%v", val) + `"`
	}
}
