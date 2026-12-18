package common

import (
	jsoniter "github.com/json-iterator/go"
)

// MonitorServer 自定义服务器监控数据
type MonitorServer struct {
	Type     string        `json:"type"`
	Host     string        `json:"-"`
	Interval int           `json:"-"`
	Result   string        `json:"-"`
	Stop     chan struct{} `json:"-"`
}

// Traffic 与同一轮的累计流量一起发布。发布后不再修改其中的映射或切片。
type Traffic struct {
	TrafficCounters    map[string][2]uint64 `json:"traffic_counters,omitempty"`
	TrafficStandby     map[string]Standby   `json:"traffic_standby,omitempty"`
	TrafficExplicit    bool                 `json:"traffic_explicit,omitempty"`
	TrafficUnavailable bool                 `json:"traffic_unavailable,omitempty"`
	TrafficOverlap     bool                 `json:"traffic_overlap,omitempty"`
	TrafficBootID      string               `json:"traffic_boot_id,omitempty"`
}

type Standby struct {
	Bytes [2]uint64 `json:"bytes"`
	Ports []string  `json:"ports"`
}

// NetworkStats 整组缺失表示没有有效流量样本，零值表示实测为零。
type NetworkStats struct {
	NetworkRx  int64  `json:"network_rx"`
	NetworkTx  int64  `json:"network_tx"`
	NetworkIn  uint64 `json:"network_in"`
	NetworkOut uint64 `json:"network_out"`
}

// ServerStatus 完整状态数据结构
type ServerStatus struct {
	Uptime        uint64          `json:"uptime"`
	Load1         jsoniter.Number `json:"load_1"`
	Load5         jsoniter.Number `json:"load_5"`
	Load15        jsoniter.Number `json:"load_15"`
	MemoryTotal   uint64          `json:"memory_total"`
	MemoryUsed    uint64          `json:"memory_used"`
	SwapTotal     uint64          `json:"swap_total"`
	SwapUsed      uint64          `json:"swap_used"`
	HddTotal      uint64          `json:"hdd_total"`
	HddUsed       uint64          `json:"hdd_used"`
	HddIncomplete bool            `json:"hdd_incomplete,omitempty"`
	CPU           jsoniter.Number `json:"cpu"`
	CPUCores      int             `json:"cpu_cores"`
	CPUModel      string          `json:"cpu_model"`
	OS            string          `json:"os"`
	Traffic
	*NetworkStats
	Online4 *bool    `json:"online4,omitempty"`
	Online6 *bool    `json:"online6,omitempty"`
	PingCU  *float64 `json:"ping_10010,omitempty"`
	PingCM  *float64 `json:"ping_10086,omitempty"`
	PingCT  *float64 `json:"ping_189,omitempty"`
	TimeCU  int      `json:"time_10010"`
	TimeCT  int      `json:"time_189"`
	TimeCM  int      `json:"time_10086"`
	TCP     int      `json:"tcp"`
	UDP     int      `json:"udp"`
	Process int      `json:"process"`
	Thread  int      `json:"thread"`
	IoRead  int64    `json:"io_read"`
	IoWrite int64    `json:"io_write"`
	Custom  string   `json:"custom"`
}
