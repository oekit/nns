package metadata

import (
	"regexp"
	"strings"
)

// ServiceName 服务全名，包含区域、业务线和协议等维度信息。
type ServiceName struct {
	FullName string `json:"full_name"`
	Region   string `json:"region"`
	Biz1     string `json:"biz1"`
	Biz2     string `json:"biz2"`
	Name     string `json:"name"`
	Protocol string `json:"protocol"`
}

// ParseServiceName 将 "region.biz1.biz2.name.protocol" 形式的全名解析为 ServiceName。
// 段数不为 5 时返回仅填充 FullName 的 ServiceName（兼容未规范化的服务名）。
// 空串返回 nil。
func ParseServiceName(fullName string) *ServiceName {
	if fullName == "" {
		return nil
	}
	parts := strings.Split(fullName, ".")
	if len(parts) != 5 {
		return &ServiceName{FullName: fullName}
	}
	return &ServiceName{
		FullName: fullName,
		Region:   parts[0],
		Biz1:     parts[1],
		Biz2:     parts[2],
		Name:     parts[3],
		Protocol: parts[4],
	}
}

// ConnectionConfig 连接配置（超时、重试、负载均衡策略）。
type ConnectionConfig struct {
	ConnTimeout  int    `json:"conn_timeout"`  // 连接超时（毫秒）
	ReadTimeout  int    `json:"read_timeout"`  // 读超时（毫秒）
	WriteTimeout int    `json:"write_timeout"` // 写超时（毫秒）
	Retry        int    `json:"retry"`         // 重试次数
	Lb           string `json:"lb"`            // 负载均衡策略
}

// ACLConfig 访问控制配置。
type ACLConfig struct {
	Acl            bool                              `json:"acl"`
	AclPolicy      string                            `json:"acl_policy"`
	AclRule        map[string]map[string]int         `json:"acl_rule"`
	AclRulePattern map[*regexp.Regexp]map[string]int `json:"-"`
}

// ServiceBasic 服务基本配置，包含超时、重试、负载均衡策略和鉴权等信息。
//
// 使用嵌入子结构体按职责分组，字段访问方式不变（Go 自动提升）：
//
//	sb.ConnTimeout        // 等价于 sb.ConnectionConfig.ConnTimeout
//	sb.Auth.Redis.Token   // 等价于 sb.AuthConfig.Auth.Redis.Token
type ServiceBasic struct {
	ConnectionConfig                 // 连接配置
	Auth             Auth            `json:"auth"`
	ACLConfig                        // 访问控制配置
	Route            Route           `json:"route"`
	Extra            any             `json:"extra"`
	Endpoints        any             `json:"endpoints"`
	TimeoutRetryCfg  []*TimeoutRetry `json:"timeout_retry_rule"`
	ServiceName      ServiceName     `json:"service_name"`
}

// TimeoutRetry 按接口维度的超时重试配置。
type TimeoutRetry struct {
	Api     string `json:"api"`
	Type    int    `json:"type"`
	Timeout int    `json:"timeout"`
	Retry   int    `json:"retry"`
	Enable  bool   `json:"enable"`
}

// Auth 各类中间件和服务的统一鉴权配置。
type Auth struct {
	MySQL         MySQLAuth         `json:"mysql"`
	Redis         RedisAuth         `json:"redis"`
	HTTP          HTTPAuth          `json:"http"`
	RocketMQ      RocketMQAuth      `json:"rocket_mq"`
	Kafka         KafkaAuth         `json:"kafka"`
	Elasticsearch ElasticsearchAuth `json:"elasticsearch"`
}

// RedisAuth Redis 鉴权配置。
type RedisAuth struct {
	Token string `json:"token"`
	User  string `json:"user"`
}

// MySQLAuth MySQL 鉴权配置。
type MySQLAuth struct {
	DBName string  `json:"dbname"`
	Master UserPsw `json:"master"`
	Slave  UserPsw `json:"slave"`
}

// UserPsw 用户名密码对。
type UserPsw struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// HTTPAuth HTTP 服务鉴权配置。
type HTTPAuth struct {
	Secret string `json:"secret"`
}

// RocketMQAuth RocketMQ 鉴权配置。
type RocketMQAuth struct {
	AccessKey string `json:"access_key"`
	SecretKey string `json:"secret_key"`
}

// KafkaAuth Kafka 鉴权配置。
type KafkaAuth struct{}

// ElasticsearchAuth Elasticsearch 鉴权配置。
type ElasticsearchAuth struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// Route 服务路由规则定义。
type Route []map[string]map[string]string

// ConnectionConfig 超时项的缺省值（毫秒，#378 单源）。
// 此前 NewServiceBasic 与 client.BindServiceBasic 双处硬编码同一组值，
// 改任一处都要靠注释互指——常量收口到本包后，两处引用同一来源，杜绝漂移。
const (
	// DefaultConnTimeoutMS 是连接超时的缺省值（毫秒）。
	DefaultConnTimeoutMS = 1000
	// DefaultReadTimeoutMS 是读超时的缺省值（毫秒）。
	DefaultReadTimeoutMS = 5000
	// DefaultWriteTimeoutMS 是写超时的缺省值（毫秒）。
	DefaultWriteTimeoutMS = 5000
	// DefaultRetry 是构造期重试次数的缺省值（NewServiceBasic 落值；
	// 字段级兜底不回填 Retry——0 是合法语义「不重试」）。
	DefaultRetry = 3
)

// NewServiceBasic 创建带有默认值的 ServiceBasic 实例。
func NewServiceBasic() *ServiceBasic {
	return &ServiceBasic{
		ConnectionConfig: ConnectionConfig{
			ConnTimeout:  DefaultConnTimeoutMS,
			ReadTimeout:  DefaultReadTimeoutMS,
			WriteTimeout: DefaultWriteTimeoutMS,
			Retry:        DefaultRetry,
			Lb:           LbRoundRobin,
		},
	}
}

// ApplyDefaultsIfZero 对未配置（<=0）的超时项回填缺省值（#378 零值兜底单源）：
// ConnTimeout → DefaultConnTimeoutMS、ReadTimeout → DefaultReadTimeoutMS、
// WriteTimeout → DefaultWriteTimeoutMS。显式配置的取值（含 1–49ms 的低延迟
// 有意取值）原样保留。
//
// 刻意**不回填** Retry 与 Lb：
//   - Retry=0 是合法语义（不重试）——回填会让「显式关闭重试」无法表达；
//     负值无意义，由消费端钳 0（client.BindServiceBasic）；
//   - Lb="" 在消费端（loadbalance.NewSelector）已回落 roundrobin，且「未配置」
//     与「配置为 roundrobin」在运维语义上是两件事。
//
// 两者的「缺省值」（DefaultRetry / LbRoundRobin）只属构造期（NewServiceBasic
// 落值），不属字段级零值兜底。
func (b *ServiceBasic) ApplyDefaultsIfZero() {
	if b.ConnTimeout <= 0 {
		b.ConnTimeout = DefaultConnTimeoutMS
	}
	if b.ReadTimeout <= 0 {
		b.ReadTimeout = DefaultReadTimeoutMS
	}
	if b.WriteTimeout <= 0 {
		b.WriteTimeout = DefaultWriteTimeoutMS
	}
}

// #139（2026-11-12 清零战役）删除了三个零引用导出成员（全工作区含
// kitex/hertz/nns-endpoint/httpx/middleware 消费仓 grep 复核均零引用）：
//   - GRPCOption：与 nns-endpoint 的 GRPCRequest 完全重叠，连测试引用都没有；
//   - ServiceBasic.GetEndpoints：仅本包测试调用（Endpoints 字段本身保留，
//     JSON 配置面不变）；
//   - ServiceBasic.GetTimeoutRetryConfig：仅本包测试调用，且 protocol/
//     serviceName 两参数从不参与匹配（假维度签名）。
//
// 导出面删除按 minor + BREAKING 声明发版（0.x 阶段 minor 允许 breaking）。
//
// #156（同战役追加）删除第四个零引用导出成员：Endpoint（Addr/Port/Meta
// 三字段）——GetEndpoints 删除后全工作区零引用（含 kitex/hertz/nns-endpoint/
// httpx/middleware 消费仓 grep 复核，2026-11-12），仅本包 TestEndpoint_JSON
// 自测自引，随类型一并删除。ServiceBasic.Endpoints 字段本身保留（JSON
// 配置面不变，#139 已声明）。
