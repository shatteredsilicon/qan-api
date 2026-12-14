module github.com/shatteredsilicon/qan-api

go 1.27.4

require (
	github.com/agtorre/gocolorize v1.0.0
	github.com/cactus/go-statsd-client v3.1.1+incompatible
	github.com/go-sql-driver/mysql v1.7.1
	github.com/hashicorp/go-version v1.7.0
	github.com/jessevdk/go-flags v1.4.0
	github.com/jmoiron/sqlx v1.3.5
	github.com/nu7hatch/gouuid v0.0.0-20131221200532-179d4d0c4d8d
	github.com/pganalyze/pg_query_go/v6 v6.1.0
	github.com/pkg/errors v0.9.1
	github.com/revel/cmd v1.1.2
	github.com/revel/config v1.1.0
	github.com/revel/modules v1.1.0
	github.com/revel/revel v1.1.0
	github.com/shatteredsilicon/ssm v0.0.0-20260724113207-9833e2a5a328
	github.com/stretchr/testify v1.11.1
	golang.org/x/net v0.62.0
	golang.org/x/tools v0.49.0
	gopkg.in/check.v1 v1.0.0-20201130134442-10cb98267c6c
	vitess.io/vitess v0.23.7
)

require (
	github.com/davecgh/go-spew v1.1.2-0.20180830191138-d8f796af33cc // indirect
	github.com/fsnotify/fsnotify v1.9.0 // indirect
	github.com/go-stack/stack v1.8.1 // indirect
	github.com/golang/glog v1.2.5 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/inconshreveable/log15 v0.0.0-20201112154412-8562bdadbbac // indirect
	github.com/kr/pretty v0.3.1 // indirect
	github.com/kr/text v0.2.0 // indirect
	github.com/lib/pq v1.10.2 // indirect
	github.com/mattn/go-colorable v0.1.14 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/planetscale/vtprotobuf v0.6.1-0.20250313105119-ba97887b0a25 // indirect
	github.com/pmezard/go-difflib v1.0.1-0.20181226105442-5d4384ee4fb2 // indirect
	github.com/revel/log15 v2.11.20+incompatible // indirect
	github.com/revel/pathtree v0.0.0-20140121041023-41257a1839e9 // indirect
	github.com/rogpeppe/go-internal v1.14.1 // indirect
	github.com/spf13/pflag v1.0.10 // indirect
	github.com/xeonx/timeago v1.0.0-rc4 // indirect
	golang.org/x/mod v0.40.0 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260831171406-18b4a7587f8a // indirect
	google.golang.org/grpc v1.83.2 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/natefinch/lumberjack.v2 v2.0.0 // indirect
	gopkg.in/stack.v0 v0.0.0-20141108040640-9b43fcefddd0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace gopkg.in/fsnotify.v1 v1.5.4 => github.com/fsnotify/fsnotify v1.5.4

replace github.com/myesui/uuid v1.0.0 => github.com/google/uuid v1.5.0

replace github.com/twinj/uuid v1.0.0 => github.com/google/uuid v1.4.0

replace github.com/jinzhu/gorm v1.9.12 => github.com/jinzhu/gorm v1.9.16
