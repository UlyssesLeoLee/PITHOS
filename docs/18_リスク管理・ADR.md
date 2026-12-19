# 18 リスク管理・アーキテクチャ決定記録

文書ID: ADR-001｜版: 0.2.0｜状態: P2 設計レビュー反映済み・G2 Gate 条件付き通過

## 1. ADR
|| ADR | 決定案 | 根拠 | 不採用案 ||
|---|---|---|---|---|
| ADR-001 | Rust stable + std-only core | 長期可搬性・独立構築 | すべてを巨大依存へ |
| ADR-002 | Turso は独立 process adapter | 更新影響・障害隔離 | SQL Engine を core 固定 |
| ADR-003 | 同一 dataset の routing-only hot swap | data migration と区別 | 任意 path の無検証切替 |
| ADR-004 | fail-closed WAL replay | サイレント破損防止 | 自動欠損切除 |
| ADR-005 | Graph/Vector/Cloud を後続 phase | Correctness first | 初版一括実装 |
| ADR-006 | 文書管理は IPA 共通フレームを参考 | 日本の工程分類とレビュー統一 | 「IPA 認証済」を無根拠に主張 |
| ADR-007 | IPC v2 に deadline/cancel/negotiation を導入 | Worker ハング対策・REV-002 解消 | v1 の無制限待機継続 |
| ADR-008 | OS ファイルロック / 単一 writer 強制 | 同一 WAL 複数プロセス破損防止・RSK-001 解消 | アプリケーション層のみの制御 |
| ADR-009 | SQL prepared statement / parameter binding 実装 | SQL injection (TH-03/RSK-002) 対策 | 文字列連結 SQL 継続 |
| ADR-010 | WAL compaction / checkpoint / snapshot 機能追加 | 起動遅延 (RSK-007)・バックアップ自動化 (RSK-005) 対策 | append-only のみ継続 |

## 2. リスク登録簿
|| ID | リスク | 重大度 | 検知/対策 | Owner | 状態 ||
|---|---|---|---|---|---|---|
| RSK-001 | 同一 WAL 複数プロセス書込破損 | Critical | OS lock/単一 writer enforcement (ADR-008) | Architect | Mitigating (V2) |
| RSK-002 | SQL injection / raw SQL | Critical | prepared binding / RBAC (ADR-009) | Security | Mitigating (V2) |
| RSK-003 | panic 時 swap admission 閉塞 | High | catch_unwind + IT-005（abort は対象外） | Engineer | **Mitigated / tested** |
| RSK-004 | Worker ハングで処理停止 | High | deadline, cancellation, supervisor (ADR-007) | Engineer | Mitigating (V2) |
| RSK-005 | 自動バックアップなし | High | snapshot + recovery test (ADR-010) | Ops | Mitigating (V2) |
| RSK-006 | Turso API version 変化 | Medium | version pin + compatibility CI | Engineer | Open |
| RSK-007 | 大きい WAL で再起動遅延 | High | compaction / LSM (ADR-010) | Engineer | Mitigating (V2) |
| RSK-008 | 失敗時 ACK 消失の不確定書込 | High | idempotency token / dedup | Architect | Open |
| RSK-009 | 未認証 plugin executable | Critical | signature, ACL, sandbox | Security | Open |
| RSK-010 | 用語上の「IPA 準拠」誤解 | Medium | documentation disclaimer | PM | Mitigated |

## 3. 主要なトレードオフ
V1 は各書込みで `sync_all` を行うため耐久化を優先し throughput は低くなり得る。CRC32 は誤り検出であって攻撃者に対する真正性保証ではない。in-memory index は読込高速だがサイズに比例した RAM と restart の再生負荷がある。すべての制限を実測/受入で再判定する。

## 4. P2 設計レビュー (G2 Gate) による新規 ADR 追加理由
| ADR | 追加理由 | 関連指摘 |
|---|---|---|
| ADR-007 | REV-002 (Worker IPC deadline/cancellation なし) が P0 リスク。V2 実装前にプロトコル仕様を確定する必要あり。 | G2-001, G2-005 |
| ADR-008 | RSK-001 (同一 WAL 複数プロセス破損) が Critical。OS レベルの排他制御を V2 で必須化。 | G2-001 |
| ADR-009 | TH-03/RSK-002 (SQL injection) が Critical。本番公開前に parameter binding を必須化。 | G2-003, REV-004 |
| ADR-010 | RSK-005/RSK-007/REV-005/REV-006 (バックアップ自動化・compaction・JSON検証) が P1 以上。V2 で統合対応。 | G2-004, G2-006 |
