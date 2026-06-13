package config

type Config struct {
	TCP struct {
		Enabled    bool
		ListenAddr string
		ReadBufferSize int
	}
	UDP struct {
		Enabled    bool
		ListenAddr string
		ReadBufferSize int
	}
	Storage struct {
		Type             string
		BatchSize        int
		FlushIntervalMs  int
		MaxQueueSize     int
		InfluxDB struct {
			Addr     string
			Token    string
			Org      string
			Bucket   string
		}
	}
	Decoder struct {
		WorkerCount int
	}
	Log struct {
		Level  string
		Format string
	}
}

func Default() *Config {
	cfg := &Config{}
	cfg.TCP.Enabled = true
	cfg.TCP.ListenAddr = ":6379"
	cfg.TCP.ReadBufferSize = 64 * 1024
	cfg.UDP.Enabled = true
	cfg.UDP.ListenAddr = ":6380"
	cfg.UDP.ReadBufferSize = 64 * 1024
	cfg.Storage.Type = "influxdb"
	cfg.Storage.BatchSize = 500
	cfg.Storage.FlushIntervalMs = 100
	cfg.Storage.MaxQueueSize = 100000
	cfg.Storage.InfluxDB.Addr = "http://localhost:8086"
	cfg.Storage.InfluxDB.Org = "oilfield"
	cfg.Storage.InfluxDB.Bucket = "lwd"
	cfg.Decoder.WorkerCount = 4
	cfg.Log.Level = "info"
	cfg.Log.Format = "json"
	return cfg
}
