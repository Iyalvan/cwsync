package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/credentials/stscreds"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/cloudwatchlogs"
	"github.com/hashicorp/consul/api"
	"gopkg.in/yaml.v2"
)

var (
	EventLogger *log.Logger
	InfoLogger  *log.Logger
	ErrorLogger *log.Logger
	FatalLogger *log.Logger
)

type Config struct {
	Consul                 ConsulConfig    `yaml:"consul"`
	AWSRegion              string          `yaml:"aws_region"`
	AWSProfile             string          `yaml:"aws_profile"`
	AWSRoleARN             string          `yaml:"aws_role_arn"`
	AWSAccessKey           string          `yaml:"aws_access_key"`
	AWSSecretKey           string          `yaml:"aws_secret_key"`
	Services               []ServiceConfig `yaml:"services"`
	OffsetFallbackDuration time.Duration   `yaml:"offset_fallback_duration"`
	// the offset is saved when an event is printed, not when the shipper delivers it,
	// so a restart re-reads this much; the shipper drops the repeats by document id
	ResumeOverlap time.Duration `yaml:"resume_overlap"`
	// cloudwatch receives events late and out of order (ex waf logs up to about 40s, rds a few seconds),
	// and a forward token never goes back for an event that lands behind ones already read,
	// so only events older than now minus this delay are read
	ReadDelay time.Duration `yaml:"read_delay"`
}

type ConsulConfig struct {
	Address string `yaml:"address"`
	Token   string `yaml:"token"`
}

type ServiceConfig struct {
	Name         string      `yaml:"name"`
	ConsulKVPath string      `yaml:"consul_kv_path"`
	LogConfigs   []LogConfig `yaml:"log_configs"`
	Destination  Destination `yaml:"destination"`
}

type LogConfig struct {
	LogGroupName    string `yaml:"log_group_name"`
	LogStreamPrefix string `yaml:"log_stream_prefix"`
}

type Destination struct {
	Type     string `yaml:"type"`
	FilePath string `yaml:"file_path"`
	FileName string `yaml:"file_name"`
}

// logEvent is the one line written to stdout for each cloudwatch event
type logEvent struct {
	// one process carries several log types, and the shipper routes on service
	Service       string `json:"service"`
	LogGroup      string `json:"log_group"`
	Stream        string `json:"stream"`
	Timestamp     int64  `json:"timestamp"`
	Seq           int    `json:"seq"` // tie-breaker for the shipper's id: rds stamps whole seconds and repeats identical lines
	IngestionTime int64  `json:"ingestion_time"`
	Message       string `json:"message"`
}

func init() {
	// stdout carries only events, so a shipper can parse it line by line
	EventLogger = log.New(os.Stdout, "", 0)
	InfoLogger = log.New(os.Stderr, "", log.Ldate|log.Ltime)
	ErrorLogger = log.New(os.Stderr, "", log.Ldate|log.Ltime)
	FatalLogger = log.New(os.Stderr, "", log.Ldate|log.Ltime)
}

func main() {
	configPath := os.Getenv("CONFIG_PATH")
	if configPath == "" {
		configPath = "config.yaml"
	}
	config := loadConfig(configPath)
	sess := createAWSSession(config)
	consulClient := setupConsulClient(config.Consul)

	for _, service := range config.Services {
		cwLogs := cloudwatchlogs.New(sess)

		for _, logConfig := range service.LogConfigs {
			go discoverLogStreams(cwLogs, service, logConfig, consulClient, config.OffsetFallbackDuration, config.ResumeOverlap, config.ReadDelay)
		}
	}

	select {}
}

// streams keep appearing after start: waf creates one only after the first matched
// request and adds more under load, and rds has moved to a new stream before
const streamDiscoveryInterval = time.Minute

func discoverLogStreams(cwLogs *cloudwatchlogs.CloudWatchLogs, service ServiceConfig, logConfig LogConfig, consulClient *api.Client, OffsetFallbackDuration, ResumeOverlap, ReadDelay time.Duration) {
	tailing := map[string]bool{}
	for {
		logStreams, err := listLogStreams(cwLogs, logConfig.LogGroupName, logConfig.LogStreamPrefix)
		if err != nil {
			// one bad log group must not stop the others, so retry on the next tick
			ErrorLogger.Printf("failed to list log streams for %s in %s: %v", service.Name, logConfig.LogGroupName, err)
		}

		for _, stream := range logStreams {
			if !tailing[stream] {
				tailing[stream] = true
				go tailLogStream(cwLogs, service, logConfig, stream, consulClient, OffsetFallbackDuration, ResumeOverlap, ReadDelay)
			}
		}
		time.Sleep(streamDiscoveryInterval)
	}
}

func loadConfig(path string) Config {
	data, err := os.ReadFile(path)
	if err != nil {
		FatalLogger.Fatalf("failed to read config file: %v", err)
	}

	var config Config
	if err := yaml.Unmarshal(data, &config); err != nil {
		FatalLogger.Fatalf("failed to unmarshal config file: %v", err)
	}
	// without a delay, events that cloudwatch receives late are silently lost
	if config.ReadDelay <= 0 {
		FatalLogger.Fatalf("read_delay must be set above zero (e.g. 2m), got %s", config.ReadDelay)
	}
	return config
}

func setupConsulClient(consulConfig ConsulConfig) *api.Client {
	config := api.DefaultConfig()
	config.Address = consulConfig.Address
	config.Token = consulConfig.Token
	client, err := api.NewClient(config)
	if err != nil {
		FatalLogger.Fatalf("failed to create Consul client: %v", err)
	}
	return client
}

func createAWSSession(config Config) *session.Session {
	sessOptions := session.Options{
		Config: aws.Config{
			Region: aws.String(config.AWSRegion),
		},
	}
	// I used profile for local testing
	if config.AWSProfile != "" {
		sessOptions.Profile = config.AWSProfile
	} else if config.AWSRoleARN != "" {
		sess := session.Must(session.NewSession(&sessOptions.Config))
		creds := stscreds.NewCredentials(sess, config.AWSRoleARN)
		sessOptions.Config.Credentials = creds
	} else if config.AWSAccessKey != "" && config.AWSSecretKey != "" {
		sessOptions.Config.Credentials = credentials.NewStaticCredentials(
			config.AWSAccessKey,
			config.AWSSecretKey, "",
		)
	} else {
		sessOptions.SharedConfigState = session.SharedConfigEnable
	}

	return session.Must(session.NewSessionWithOptions(sessOptions))
}

func listLogStreams(cwLogs *cloudwatchlogs.CloudWatchLogs, logGroupName, logStreamPrefix string) ([]string, error) {
	var logStreams []string
	err := cwLogs.DescribeLogStreamsPages(&cloudwatchlogs.DescribeLogStreamsInput{
		LogGroupName:        aws.String(logGroupName),
		LogStreamNamePrefix: aws.String(logStreamPrefix),
	}, func(page *cloudwatchlogs.DescribeLogStreamsOutput, lastPage bool) bool {
		for _, stream := range page.LogStreams {
			if strings.HasPrefix(*stream.LogStreamName, logStreamPrefix) {
				logStreams = append(logStreams, *stream.LogStreamName)
			}
		}
		return !lastPage
	})

	if err != nil {
		return nil, err
	}
	return logStreams, nil
}

func tailLogStream(cwLogs *cloudwatchlogs.CloudWatchLogs, service ServiceConfig, logConfig LogConfig, logStreamName string, consulClient *api.Client, OffsetFallbackDuration, ResumeOverlap, ReadDelay time.Duration) {
	OffsetPath := service.ConsulKVPath + "/" + logStreamName
	start := loadOffsetFromConsul(consulClient, OffsetPath, OffsetFallbackDuration, ResumeOverlap)
	//InfoLogger.Printf("Starting to tail log stream %s from timestamp %d", logStreamName, lastTimestamp)
	InfoLogger.Printf("Starting to tail log stream %s from timestamp %d (%s)", logStreamName, start, time.Unix(start/1000, 0).Format(time.RFC3339))
	retryDelay := 10 * time.Second
	maxRetryDelay := 5 * time.Minute

	// each pass reads the window [start, end) to its end; end trails now by ReadDelay,
	// so the late events of a window are in place before it is read
	for {
		end := time.Now().Add(-ReadDelay).UnixMilli()
		if end <= start {
			time.Sleep(retryDelay)
			continue
		}

		emitted := false
		var nextToken *string
		// seq is the same on every re-read: each read starts on a millisecond boundary,
		// and the read delay lets a same-timestamp group arrive in full before it is read
		var lastTimestamp int64
		seq := 0
		for {
			params := &cloudwatchlogs.GetLogEventsInput{
				LogGroupName:  aws.String(logConfig.LogGroupName),
				LogStreamName: aws.String(logStreamName),
				StartTime:     aws.Int64(start),
				EndTime:       aws.Int64(end),
				StartFromHead: aws.Bool(true),
				Limit:         aws.Int64(500),
				NextToken:     nextToken,
			}

			resp, err := cwLogs.GetLogEvents(params)

			if err != nil {
				ErrorLogger.Printf("Error getting log events for stream %s: %v", logStreamName, err)
				time.Sleep(60 * time.Second)
				continue
			}

			if len(resp.Events) > 0 {
				for _, event := range resp.Events {
					if *event.Timestamp == lastTimestamp {
						seq++
					} else {
						lastTimestamp = *event.Timestamp
						seq = 0
					}
					emitEvent(service.Name, logConfig.LogGroupName, logStreamName, seq, event)
				}
				err = saveOffsetToConsul(consulClient, OffsetPath, *resp.Events[len(resp.Events)-1].Timestamp)
				if err != nil {
					// not fatal: tailing goes on and the next batch saves again
					ErrorLogger.Printf("Error saving offset to Consul: %v", err)
				}
				emitted = true
			}

			// the token comes back unchanged once the window is read to its end
			if nextToken != nil && *resp.NextForwardToken == *nextToken {
				break
			}
			nextToken = resp.NextForwardToken
		}
		start = end

		if emitted {
			retryDelay = 10 * time.Second
		} else if retryDelay < maxRetryDelay {
			retryDelay *= 2
		}
		time.Sleep(retryDelay)
	}
}

func emitEvent(serviceName, logGroupName, logStreamName string, seq int, event *cloudwatchlogs.OutputLogEvent) {
	// newlines in the message are escaped, so a multi-line record stays on one line
	line, _ := json.Marshal(logEvent{ // only strings and integers, so it cannot fail
		Service:       serviceName,
		LogGroup:      logGroupName,
		Stream:        logStreamName,
		Timestamp:     aws.Int64Value(event.Timestamp),
		Seq:           seq,
		IngestionTime: aws.Int64Value(event.IngestionTime),
		Message:       aws.StringValue(event.Message),
	})
	EventLogger.Println(string(line))
}

func saveOffsetToConsul(consulClient *api.Client, kvPath string, lastTimestamp int64) error {
	kvPair := &api.KVPair{
		Key:   kvPath,
		Value: []byte(fmt.Sprintf("%d", lastTimestamp)),
	}
	_, err := consulClient.KV().Put(kvPair, nil)
	return err
}

func loadOffsetFromConsul(consulClient *api.Client, kvPath string, OffsetFallbackDuration, ResumeOverlap time.Duration) int64 {
	var lastTimestamp int64
	kvPair, _, err := consulClient.KV().Get(kvPath, nil)
	if err != nil {
		FatalLogger.Fatalf("Failed to load offset from Consul: %v", err)
	}

	if kvPair == nil {
		InfoLogger.Printf("Offset not found in Consul, using default timestamp of %s", OffsetFallbackDuration)
		return time.Now().UTC().Add(-OffsetFallbackDuration).UnixMilli()
	} else {
		lastTimestamp, err = strconv.ParseInt(string(kvPair.Value), 10, 64)
		if err != nil {
			FatalLogger.Fatalf("Failed to parse offset from Consul: %v", err)
		}
	}

	return lastTimestamp - ResumeOverlap.Milliseconds()
}
