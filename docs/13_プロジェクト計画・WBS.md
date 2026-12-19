# 13 プロジェクト計画・WBS

文書ID: PMP-001｜版: 0.3.0｜状態: P2 設計レビュー完了 (G2 Gate 条件付き通過) 反映

## 1. フェーズと退出条件
|| フェーズ | 作業 | 出口ゲート ||
|---|---|---|---|
| P0 | 要件確定、IPA 参考範囲、セキュリティ境界 | REQ/NFR 合意、リスク責任決定 |
| P1/V1 | trait、registry、WAL、worker、IPC、manifest、CLI | **完了**: UT/IT/ST の Must pass (全 16 テスト PASS) + Windows 検証 (`cargo fmt`/`clippy`/`test`/`build --release` 合格) |
| P2 | Graph/Vector/JSON schema/.NEMA、Catalog、認証、backup、観測性 | **設計レビュー完了 (G2 条件付き通過)**。負荷/セキュリティ/移行評価へ進む。条件: DSD-002 作成後、各 Stream 実装前レビュー実施 |
| P3 | 独自 B+Tree/LSM、WAL 改修、MVCC、SQL parser/optimizer | 故障注入、差分・性能・互換性試験 |
| P4 | 複数エンジン整合性、クラスタリング任意 | 正常/故障時の整合性証明 |

## 2. RACI（暫定）
|| 役割 | 要件 | 設計 | 実装 | UT/IT/ST | 出荷 ||
|---|---|---|---|---|---|---|
| Product Owner | A | C | I | A | A |
| Architect | R | A | C | C | C |
| Engineer | C | R | R | R | C |
| QA | C | C | C | A/R | R |
| Security reviewer | C | C | C | R | C |

A=最終説明責任、R=実行責任、C=相談、I=通知。少人数の場合でも責任ロールを分けてレビュー記録を残す。

## 3. 変更優先度
P0: 失敗時データ破損回避。P1: 主要機能。P2: 体験/性能。P3: 高度最適化。新機能は要件定義→基本→詳細→UT/IT/ST 差分承認後に取り込む。

## 4. P2 実装ストリーム計画 (G2 Gate 通過後の実行計画)
| Stream | 領域 | 担当 | 依存 | 着手条件 | 主要成果物 |
|---|---|---|---|---|---|
| **Stream A** | Graph/Vector Plugin | Engineer | IPC v2 (Stream E) | DSD-002 完了・レビュー | `adapters/graph-worker/`, `adapters/vector-worker/`, IPC v2 対応、スキーマ検証、エラー処理 |
| **Stream B** | Catalog/Schema | Engineer | IPC v2 (Stream E) | DSD-002 完了・レビュー | `src/catalog.rs`, `src/schema.rs`, メタデータ統一、移行パス、検証網羅性 |
| **Stream C** | Auth/Audit | Security Reviewer + Engineer | Catalog (Stream B) | DSD-002 完了・レビュー | `src/auth.rs`, `src/audit.rs`, 権限モデル、監査ログ、セキュリティ境界 |
| **Stream D** | Backup/Restore | Engineer + Ops | Catalog (Stream B) | DSD-002 完了・レビュー | `src/backup.rs`, スナップショット、増分バックアップ、RPO/RTO 測定、復旧ドリル |
| **Stream E** | IPC v2 | Architect + Engineer | なし (基盤) | DSD-002 完了・レビュー | `src/wire.rs` (v2), `src/process.rs` (v2), protocol negotiation, deadline, cancel, CANCEL/DEADLINE |

## 5. P2 統合テスト計画 (Stream 完了後の結合確認)
| テストファイル | 対象機能 | 期待ケース |
|---|---|---|
| `tests/it_graph.rs` | Graph Worker + Catalog + Auth | ノード/辺 CRUD, スキーマ検証, 認可チェック |
| `tests/it_vector.rs` | Vector Worker + Catalog + Auth | ベクトル Upsert/ANN, スキーマ検証, 認可チェック |
| `tests/it_auth_audit.rs` | Auth + Audit + PluginManager | 認可判定の監査ログ出力, ロール継承 |
| `tests/it_backup.rs` | Backup + Catalog + Graph/Vector | バックアップ/リストア, カタログスキーマ復元 |
| `tests/it_ipc_v2.rs` | IPC v2 + Graph/Vector | Protocol negotiation, CANCEL/DEADLINE |

## 6. CI/品質ゲート (v0.3.0 時点の達成状況)
| 項目 | V1 達成 | V2 目標 |
|---|---|---|
| `cargo fmt --all` | ✅ PASS | 必須継続 |
| `cargo clippy --all-targets -- -D warnings` | ✅ PASS (ローカル確認済み) | 必須継続 |
| `cargo test --all-targets` | ✅ 16/16 PASS | 全統合テスト追加後も全 PASS |
| `cargo build --release` | ✅ PASS | 全バイナリ生成 |
| GitHub Actions (ubuntu-latest/windows-latest) | 設計済み (`.github/workflows/ci.yml`) | core job green 維持 |
| ローカル Windows 11 (`scripts/verify.ps1`) | 設計済み | 全ステップ PASS |
