package storage

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyendpoints "github.com/aws/smithy-go/endpoints"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

type remote struct {
	preferChecksum bool
	client         *s3.Client
	signer         *s3.PresignClient
	bucket         *string
	public         *url.URL
}

type publicEndpointResolver struct{}

func (publicEndpointResolver) ResolveEndpoint(ctx context.Context, params s3.EndpointParameters) (smithyendpoints.Endpoint, error) {
	// The public URL already addresses the bucket. Keep Bucket on the operation.
	params.Bucket = nil
	return s3.NewDefaultEndpointResolverV2().ResolveEndpoint(ctx, params)
}

func newRemote(c Config) *remote {
	client := func(endpoint string, public bool) *s3.Client {
		cfg := aws.Config{Region: c.Region, Credentials: credentials.NewStaticCredentialsProvider(c.AccessKey, c.Secret, c.SessionToken),
			HTTPClient:                 &http.Client{Timeout: 2 * time.Minute, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
			RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired, ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired}
		return s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.UsePathStyle = c.PathStyle
			if public {
				o.EndpointResolverV2 = publicEndpointResolver{}
			}
			if endpoint != "" {
				o.BaseEndpoint = &endpoint
			}
		})
	}
	api := client(c.Endpoint, false)
	play := api
	var public *url.URL
	if c.SignEndpoint != "" {
		play = client(c.SignEndpoint, true)
		if c.PublicEndpoint != "" {
			public, _ = url.Parse(c.PublicEndpoint)
		}
	} else if c.PublicEndpoint != "" {
		play = client(c.PublicEndpoint, true)
	}
	return &remote{c.PreferChecksum, api, s3.NewPresignClient(play), &c.Bucket, public}
}

func classify(e error) error {
	var api smithy.APIError
	if errors.As(e, &api) && api.ErrorCode() == "NoSuchBucket" {
		return e
	}
	var resp *smithyhttp.ResponseError
	if errors.As(e, &resp) {
		switch resp.HTTPStatusCode() {
		case 404:
			return ErrNotFound
		case 412:
			return ErrExists
		case 416:
			return ErrRange
		}
	}
	return e
}

func (r *remote) head(ctx context.Context, k string) (Info, error) {
	x, e := r.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: r.bucket, Key: &k})
	if e != nil {
		return Info{}, classify(e)
	}
	return Info{aws.ToInt64(x.ContentLength), x.Metadata["sha256"], aws.ToString(x.ContentType)}, nil
}

func (r *remote) get(ctx context.Context, k, br string) (*http.Response, error) {
	in := &s3.GetObjectInput{Bucket: r.bucket, Key: &k}
	if br != "" {
		in.Range = &br
	}
	x, e := r.client.GetObject(ctx, in)
	if e != nil {
		return nil, classify(e)
	}
	h := make(http.Header)
	h.Set("Content-Type", aws.ToString(x.ContentType))
	h.Set("Accept-Ranges", "bytes")
	n := aws.ToInt64(x.ContentLength)
	h.Set("Content-Length", strconv.FormatInt(n, 10))
	status := 200
	if x.ContentRange != nil {
		status = 206
		h.Set("Content-Range", *x.ContentRange)
	}
	if br != "" && status != 206 {
		x.Body.Close()
		return nil, ErrUnsupported
	}
	return &http.Response{Body: x.Body, Header: h, StatusCode: status, ContentLength: n}, nil
}

func (r *remote) delete(ctx context.Context, k string) error {
	_, e := r.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: r.bucket, Key: &k})
	// A gateway 404 alone cannot prove the object is gone.
	var api smithy.APIError
	if errors.As(e, &api) && api.ErrorCode() == "NoSuchKey" {
		return ErrNotFound
	}
	return e
}

func (r *remote) sign(ctx context.Context, k string, ttl time.Duration, download bool) (string, error) {
	in := &s3.GetObjectInput{Bucket: r.bucket, Key: &k}
	if download {
		in.ResponseContentDisposition = aws.String("attachment")
	}
	out, e := r.signer.PresignGetObject(ctx, in, func(o *s3.PresignOptions) { o.Expires = ttl })
	if e != nil {
		return "", e
	}
	if r.public == nil {
		return out.URL, nil
	}
	// The reverse proxy restores the signed Host and forwards the original URI.
	u, err := url.Parse(out.URL)
	if err != nil {
		return "", err
	}
	u.Scheme, u.Host = r.public.Scheme, r.public.Host
	return u.String(), nil
}

const partSize = 16 << 20

func (r *remote) put(ctx context.Context, k string, src io.ReaderAt, n int64, o PutOptions) error {
	var cond, media *string
	if o.IfAbsent {
		cond = aws.String("*")
	}
	if o.ContentType != "" {
		media = &o.ContentType
	}
	meta := map[string]string{"sha256": o.SHA256}
	if o.IfAbsent && n > 5<<30 {
		return ErrUnsupported
	}
	if n <= partSize || o.IfAbsent {
		var checksum *string
		if r.preferChecksum {
			checksum = aws.String(encodedDigest(o.SHA256))
		}
		_, e := r.client.PutObject(ctx, &s3.PutObjectInput{ChecksumSHA256: checksum, Bucket: r.bucket, Key: &k, ContentType: media, Metadata: meta, IfNoneMatch: cond, ContentLength: &n, Body: io.NewSectionReader(src, 0, n)})
		return classify(e)
	}
	if n > 10000*int64(partSize) {
		return ErrUnsupported
	}
	start, e := r.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: r.bucket, Key: &k, ContentType: media, Metadata: meta})
	if e != nil {
		return e
	}
	done := false
	defer func() {
		if !done {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_, _ = r.client.AbortMultipartUpload(cleanup, &s3.AbortMultipartUploadInput{Bucket: r.bucket, Key: &k, UploadId: start.UploadId})
		}
	}()
	var parts []types.CompletedPart
	for off := int64(0); off < n; off += partSize {
		size := min(n-off, partSize)
		num := int32(len(parts) + 1)
		x, e := r.client.UploadPart(ctx, &s3.UploadPartInput{Bucket: r.bucket, Key: &k, UploadId: start.UploadId, PartNumber: &num, ContentLength: &size, Body: io.NewSectionReader(src, off, size)})
		if e != nil {
			return e
		}
		parts = append(parts, types.CompletedPart{ETag: x.ETag, PartNumber: &num})
	}
	_, e = r.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: r.bucket, Key: &k, UploadId: start.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	done = e == nil
	return classify(e)
}

func encodedDigest(digest string) string {
	b, _ := hex.DecodeString(digest)
	return base64.StdEncoding.EncodeToString(b)
}
func (r *remote) matchesChecksum(ctx context.Context, k, digest string) bool {
	out, err := r.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: r.bucket, Key: &k, ChecksumMode: types.ChecksumModeEnabled})
	return err == nil && out.ChecksumSHA256 != nil && *out.ChecksumSHA256 == encodedDigest(digest)
}
