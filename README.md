# go-storage

Go 1.27 对象存储 SDK，支持本地目录和 S3 兼容服务。

```sh
go get github.com/zhangjf108/go-storage@v0.2.2
```

使用 `import "github.com/zhangjf108/go-storage"`，包名为 storage。
业务系统可通过 `storage.NewProfiles(active, stores)` 直接加载数据库配置。也可以从 [本地](examples/local.json) 或 [S3](examples/storage.json) 示例创建私有配置文件，填入自己的凭据。本地目录需预先建立，SigningKey 至少 32 字节。将 Profiles 作为 HTTP handler 挂载到 PublicEndpoint 对应的路径，并用 Profiles.Key 生成对象键。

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

Put 从 io.ReaderAt 偏移 0 读取指定长度，调用期间源文件应保持不变。可传入预期 SHA256。普通 S3 写入超过 16 MiB 时顺序分片，最多 10000 片，失败时尝试中止。条件写入固定使用单次 If-None-Match，最大 5 GiB，首次会探测网关，拒绝不支持的实例。默认完整回读校验。支持 SHA-256 的 S3 服务可以设置 PreferChecksum 为 true，单次写入会携带校验和，服务端未返回匹配的完整摘要时回退到完整回读。分片组合摘要仍需回读。Local 通过临时文件和原子发布写入，Head 重新计算摘要，类型按扩展名推断。

Get 接受单段 HTTP Range 或空字符串，调用方关闭返回的 Body。另提供 Head、Exists、Verify、Delete、PresignGet、Check。使用 errors.Is 判断 ErrExists、ErrNotFound、ErrRange、ErrIntegrity 和 ErrUnsupported。签名有效期 1 秒至 7 天。

## S3 播放域名

`PublicEndpoint` 填写已绑定桶的完整播放地址，例如 `https://zross.zuoring.com`。签名时直接使用该地址和对象键，不再向域名或路径添加桶名。若原先填写的是公共 S3 服务地址，请改为包含桶名的完整地址。留空时沿用读写端点和 `PathStyle` 的寻址规则。

使用反向代理时，设置 `SignEndpoint` 为带桶名的完整 HTTPS 源站地址，`PublicEndpoint` 为代理地址。SDK 使用源站地址签名，再替换协议和主机。两者的路径必须一致。Nginx 应恢复签名时的 Host，保留请求路径和查询参数。只设置 SignEndpoint 时直接返回源站签名链接。两项都留空时使用 Endpoint 和 PathStyle。

## S3 业务前缀

在 Stores 的 S3 实例中设置 `"Prefix": "media/"` 后，`profiles.Key("audio/a.mp3")` 返回 `media/audio/a.mp3`。前缀末尾的斜杠可省略。将返回的完整键用于 Resolve、Put 和后续读写。直接调用 Store.Put 不会自动添加前缀。

业务前缀不能占用 `_storage/`，各实例的前缀不能相同或互相包含。启用前请确认该目录没有需要按旧逻辑路由的对象。业务前缀键不含位置指纹，需保留前缀与存储位置的对应关系。已有 `_storage/` 键仍按原规则解析。省略 Prefix 或留空时，S3 原样使用传入的键。Resolve 优先匹配历史命名空间和显式前缀，其余键交给当前无前缀的活动 S3 实例。请避开保留路径。切换活动实例前需迁移无前缀对象或另行保存路由信息。

## 开发

```sh
go test -race ./...
go vet ./...
# 可选，在隔离 Moto 服务 127.0.0.1:19473 预建 storage-test 桶
STORAGE_MOTO=1 go test -race -count=1 ./...
```

本地新键和历史 S3 指纹键包含位置指纹，绑定驱动、本地绝对路径或 S3 Region、Bucket 和读写 Endpoint。更换这些字段需新建实例，保留原实例供历史读取。可轮换凭据及 PublicEndpoint。旧键没有指纹，仍依赖原配置。使用 Profiles.Resolve 定位存储，独立 Store 不解析实例标识。升级时先升级所有读取端，再启用新写入。运行中本地根目录消失或被替换会返回 ErrRootUnavailable。
