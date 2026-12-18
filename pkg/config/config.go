package config

import (
	"flag"
	"fmt"
	"log"
	"math"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Server              string
	Port                int
	User                string
	Password            string
	Interval            float64
	IsVnstat            bool
	CU                  string
	CT                  string
	CM                  string
	ProbePort           int
	ProbeProtocolPrefer string
	Debug               bool
}

func LoadConfig() *Config {
	host := flag.String("host", "", "主机地址")
	port := flag.Int("port", 35601, "主机端口")
	user := flag.String("user", "", "客户端用户名")
	password := flag.String("password", "", "客户端密码")
	interval := flag.Float64("interval", 1.0, "数据发送间隔(秒)")
	dsn := flag.String("dsn", "", "DSN 格式: username:password@host:port")
	vnstat := flag.Bool("vnstat", false, "使用 vnstat 获取网络流量(仅Linux)")
	cu := flag.String("cu", "cu.tz.cloudcpp.com", "CU 探针地址")
	ct := flag.String("ct", "ct.tz.cloudcpp.com", "CT 探针地址")
	cm := flag.String("cm", "cm.tz.cloudcpp.com", "CM 探针地址")
	probePort := flag.Int("probePort", 80, "探针端口")
	proto := flag.String("proto", "ipv4", "探针协议偏好(ipv4或ipv6)")
	debug := flag.Bool("debug", false, "开启调试模式")

	flag.Parse()

	cfg := &Config{
		Server:              *host,
		Port:                *port,
		User:                *user,
		Password:            *password,
		Interval:            *interval,
		IsVnstat:            *vnstat,
		CU:                  *cu,
		CT:                  *ct,
		CM:                  *cm,
		ProbePort:           *probePort,
		ProbeProtocolPrefer: *proto,
		Debug:               *debug,
	}

	if *dsn != "" {
		if err := cfg.parseDSN(*dsn); err != nil {
			log.Fatal(err)
		}
	}

	cfg.validate()
	return cfg
}

func IntervalDuration(seconds float64) (time.Duration, error) {
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds <= 0 {
		return 0, fmt.Errorf("interval must be a finite positive number")
	}
	nanos := seconds * float64(time.Second)
	if nanos < float64(time.Millisecond) {
		return 0, fmt.Errorf("interval must be at least 1ms")
	}
	if nanos > float64(math.MaxInt64)/5 {
		return 0, fmt.Errorf("five-times interval overflows time.Duration")
	}
	duration := time.Duration(nanos)
	if duration <= 0 || duration > time.Duration(math.MaxInt64/5) {
		return 0, fmt.Errorf("interval cannot be represented safely")
	}
	return duration, nil
}

func (c *Config) parseDSN(dsn string) error {
	at := strings.LastIndex(dsn, "@")
	if at < 0 {
		return fmt.Errorf("DSN 格式错误, 缺少 @ 符号, 应为 username:password@host:port")
	}
	auth := dsn[:at]
	colon := strings.IndexByte(auth, ':')
	if colon < 0 {
		return fmt.Errorf("DSN 格式错误, 缺少 : 号符, 应为 username:password@host:port")
	}
	user, password := auth[:colon], auth[colon+1:]
	if user == "" || password == "" {
		return fmt.Errorf("DSN 用户名和密码不能为空")
	}

	endpoint := dsn[at+1:]
	if endpoint == "" {
		return fmt.Errorf("DSN 主机地址不能为空")
	}
	host, portText, hasPort, err := splitDSNEndpoint(endpoint)
	if err != nil {
		return err
	}
	if host == "" {
		return fmt.Errorf("DSN 主机地址不能为空")
	}
	port := c.Port
	if hasPort {
		port, err = strconv.Atoi(portText)
		if err != nil || port < 1 || port > 65535 {
			return fmt.Errorf("DSN 端口号必须在1到65535之间")
		}
	}
	c.User, c.Password, c.Server, c.Port = user, password, host, port
	return nil
}

func splitDSNEndpoint(endpoint string) (host, port string, hasPort bool, err error) {
	if strings.HasPrefix(endpoint, "[") {
		close := strings.IndexByte(endpoint, ']')
		if close < 0 {
			return "", "", false, fmt.Errorf("DSN IPv6 地址缺少 ]")
		}
		host = endpoint[1:close]
		rest := endpoint[close+1:]
		if rest == "" {
			return host, "", false, nil
		}
		if !strings.HasPrefix(rest, ":") || len(rest) == 1 {
			return "", "", false, fmt.Errorf("DSN 端口格式错误")
		}
		return host, rest[1:], true, nil
	}
	colonCount := strings.Count(endpoint, ":")
	if colonCount == 0 {
		return endpoint, "", false, nil
	}
	if colonCount != 1 {
		return "", "", false, fmt.Errorf("DSN IPv6 地址必须使用方括号")
	}
	parts := strings.SplitN(endpoint, ":", 2)
	if parts[1] == "" {
		return "", "", false, fmt.Errorf("DSN 端口格式错误")
	}
	return parts[0], parts[1], true, nil
}

func (c *Config) validate() {
	if c.Port < 1 || c.Port > 65535 {
		log.Fatal("端口号必须在1到65535之间")
	}
	if c.ProbePort < 1 || c.ProbePort > 65535 {
		log.Fatal("探针端口号必须在1到65535之间")
	}
	if _, err := IntervalDuration(c.Interval); err != nil {
		log.Fatal(err)
	}
	if c.Server == "" || c.User == "" || c.Password == "" {
		log.Fatal("主机地址、用户名和密码不能为空")
	}

	switch strings.ToLower(c.ProbeProtocolPrefer) {
	case "ipv4":
		c.ProbeProtocolPrefer = "ip4"
	case "ipv6":
		c.ProbeProtocolPrefer = "ip6"
	default:
		c.ProbeProtocolPrefer = "ip"
	}
}
