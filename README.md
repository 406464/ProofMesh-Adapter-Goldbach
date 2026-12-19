# Goldbach 离线适配器

提取 [ProofMesh 828074bf 的状态转换规则](https://github.com/ProofMesh-org/ProofMesh/blob/828074bfe5dc8951fca03d5e4c856519ac3d8d5d/rust/crates/pm-domain/src/goldbach_outbox.rs)，保留原始 MIT 许可。

```sh
cargo test --locked
cargo run --locked --quiet < examples/event.json
```

CLI 读取最多 16 KiB 的离线事件，对已接受的根合并候选仅输出 `needs_recheck`，其余合法事件输出 `ignore`。任何结果均无外部副作用。接入前需验签、核对项目授权、最新根版本、最终证据和官方回执。正式提交仅允许通过受控网关和官方工具，禁止提交凭据、真实待验证材料或 KProof。

## 协作

使用 Rust 1.88+，建议在 Linux 运行。参见[主仓架构提案](https://github.com/ProofMesh-org/ProofMesh/issues/885)和[本仓首期任务](https://github.com/ProofMesh-org/ProofMesh-Adapter-Goldbach/issues/1)。开发变更请基于 `dev`，稳定基线保留在 `main`。
