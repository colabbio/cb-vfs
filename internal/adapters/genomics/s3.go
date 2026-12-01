// s3.go — S3/MinIO backend helpers for the genomics adapter.
package genomics

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// s3Object is a lightweight S3 object listing entry.
type s3Object struct {
	Key  string
	Size int64
}

// newS3Client creates an S3 client, optionally pointing to a custom endpoint (MinIO)
// or using unsigned anonymous credentials for public Open Data buckets.
func newS3Client(ctx context.Context, endpoint, region string, anonymous bool) (*s3.Client, error) {
	opts := []func(*config.LoadOptions) error{
		config.WithRetryMaxAttempts(5),
	}
	if region != "" {
		opts = append(opts, config.WithRegion(region))
	} else {
		opts = append(opts, config.WithRegion("us-east-1")) // default, required by SDK
	}
	if anonymous {
		opts = append(opts, config.WithCredentialsProvider(aws.AnonymousCredentials{}))
	}

	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("S3 config: %w", err)
	}

	clientOpts := []func(*s3.Options){}
	if endpoint != "" {
		clientOpts = append(clientOpts, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true // required for MinIO
		})
	}
	return s3.NewFromConfig(cfg, clientOpts...), nil
}

// listS3Objects pages through a bucket listing and returns all matching objects.
func listS3Objects(ctx context.Context, client *s3.Client, bucket, prefix string) ([]s3Object, error) {
	var objects []s3Object
	paginator := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix),
	})
	for paginator.HasMorePages() {
		var page *s3.ListObjectsV2Output
		var pageErr error
		for attempt := 1; attempt <= 4; attempt++ {
			page, pageErr = paginator.NextPage(ctx)
			if pageErr == nil {
				break
			}
			time.Sleep(time.Duration(attempt*500) * time.Millisecond)
		}
		if pageErr != nil {
			return nil, fmt.Errorf("S3 list objects (bucket=%s, prefix=%s): %w", bucket, prefix, pageErr)
		}
		for _, obj := range page.Contents {
			objects = append(objects, s3Object{
				Key:  aws.ToString(obj.Key),
				Size: aws.ToInt64(obj.Size),
			})
		}
	}
	return objects, nil
}

// findS3Index checks whether an index object exists in S3/MinIO (first in listedSizes map, then via HeadObject).
func findS3Index(ctx context.Context, client *s3.Client, bucket, objKey, endpoint, format string, listedSizes map[string]int64) (string, int64, error) {
	candidates, ok := indexExts[format]
	if !ok {
		return "", 0, nil
	}

	base := objKey
	for _, ext := range extMap[format] {
		if strings.HasSuffix(strings.ToLower(base), ext) {
			base = base[:len(base)-len(ext)]
			break
		}
	}

	var candidateKeys []string
	for _, idxExt := range candidates {
		candidateKeys = append(candidateKeys, base+idxExt)
	}
	if format == "bam" {
		candidateKeys = append(candidateKeys, objKey+".bai")
	}

	for _, candidate := range candidateKeys {
		if sz, found := listedSizes[candidate]; found && sz > 0 {
			if endpoint != "" {
				return fmt.Sprintf("%s/%s/%s", strings.TrimRight(endpoint, "/"), bucket, candidate), sz, nil
			}
			return fmt.Sprintf("s3://%s/%s", bucket, candidate), sz, nil
		}
	}

	for _, candidate := range candidateKeys {
		head, err := client.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: aws.String(bucket),
			Key:    aws.String(candidate),
		})
		if err == nil {
			var sz int64
			if head.ContentLength != nil {
				sz = *head.ContentLength
			}
			if endpoint != "" {
				return fmt.Sprintf("%s/%s/%s", strings.TrimRight(endpoint, "/"), bucket, candidate), sz, nil
			}
			return fmt.Sprintf("s3://%s/%s", bucket, candidate), sz, nil
		}
	}
	return "", 0, fmt.Errorf("index not found in S3 for s3://%s/%s (tried %v)", bucket, objKey, candidates)
}
