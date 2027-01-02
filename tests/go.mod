module github.com/mrchypark/daramjwee/tests

go 1.26.1

require (
	github.com/Azure/azure-sdk-for-go/sdk/azcore v1.24.1
	github.com/Azure/azure-sdk-for-go/sdk/storage/azblob v1.8.4
	github.com/mrchypark/daramjwee v0.19.0
	github.com/mrchypark/daramjwee/pkg/store/objectstore v0.19.0
	github.com/stretchr/testify v1.12.1
)

require (
	github.com/Azure/azure-sdk-for-go/sdk/storage/internal v0.1.0 // indirect
	github.com/apache/arrow-go/v18 v18.7.0 // indirect
	github.com/goccy/go-json v0.10.6 // indirect
	github.com/google/flatbuffers v25.12.19+incompatible // indirect
	github.com/klauspost/compress v1.20.1 // indirect
	github.com/klauspost/cpuid/v2 v2.4.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.28 // indirect
	github.com/zeebo/xxh3 v1.1.0 // indirect
	golang.org/x/exp v0.0.0-20260813180055-c1d0aacb2297 // indirect
)

require (
	github.com/Azure/azure-sdk-for-go/sdk/internal v1.13.1 // indirect
	github.com/mrchypark/daramjwee/pkg/store/objectstore/azure v0.19.0
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/crypto v0.61.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
)

replace (
	github.com/mrchypark/daramjwee => ..
	github.com/mrchypark/daramjwee/pkg/store/objectstore => ../pkg/store/objectstore
)

replace github.com/mrchypark/daramjwee/pkg/store/objectstore/azure => ../pkg/store/objectstore/azure
