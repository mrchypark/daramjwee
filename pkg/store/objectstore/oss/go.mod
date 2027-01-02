module github.com/mrchypark/daramjwee/pkg/store/objectstore/oss

go 1.26.1

require (
	github.com/aliyun/alibabacloud-oss-go-sdk-v2 v1.2.1
	github.com/mrchypark/daramjwee/pkg/store/objectstore v0.19.0
)

require (
	github.com/mrchypark/daramjwee v0.19.0 // indirect
	golang.org/x/time v0.4.0 // indirect
)

replace github.com/mrchypark/daramjwee/pkg/store/objectstore => ..
