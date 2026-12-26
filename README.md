# go-storage

Go 1.27 对象存储 SDK，支持本地目录和 S3 兼容服务。

```sh
go get github.com/zhangjf108/go-storage@v0.1.0
```

使用 `import "github.com/zhangjf108/go-storage"`，包名为 storage。
从 [本地](examples/local.json) 或 [S3](examples/storage.json) 示例创建私有配置文件，填入自己的凭据。本地目录需预先建立，SigningKey 至少 32 字节。将 Profiles 作为 HTTP handler 挂载到 PublicEndpoint 对应的路径，并用 Profiles.Key 生成对象键。

```sh
go run ./cmd/storage-check -config /path/to/storage.json -conditional
```

检查命令写入、读取并删除随机对象，需要相应权限。-conditional 额外验证同名写入被拒绝。

## Go 调用

```go
store, err := storage.New(cfg)
if err != nil {
    return err
}
info, err := store.Put(ctx, key, file, size, storage.PutOptions{
    ContentType: "audio/mpeg",
    IfAbsent: true,
})
if err != nil {
    return err
}
_ = info // 保存大小、SHA256 和业务归属
```

Put 从 io.ReaderAt 偏移 0 读取指定长度，调用期间源文件应保持不变。可传入预期 SHA256。普通 S3 写入超过 16 MiB 时顺序分片，最多 10000 片，失败时尝试中止。条件写入固定使用单次 If-None-Match，最大 5 GiB，首次会探测网关，拒绝不支持的实例。每次成功的 S3 写入后都会 HEAD 并完整 GET 校验，需预算额外读取流量和时间。Local 通过临时文件和原子发布写入，Head 重新计算摘要，类型按扩展名推断。

Get 接受单段 HTTP Range 或空字符串，调用方关闭返回的 Body。另提供 Head、Exists、Verify、Delete、PresignGet、Check。使用 errors.Is 判断 ErrExists、ErrNotFound、ErrRange、ErrIntegrity 和 ErrUnsupported。签名有效期 1 秒至 7 天。

## 开发

```sh
go test -race ./...
go vet ./...
# 可选，在隔离 Moto 服务 127.0.0.1:19473 预建 storage-test 桶
STORAGE_MOTO=1 go test -race -count=1 ./...
```
