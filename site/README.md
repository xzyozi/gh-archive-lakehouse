# OctoPulse Static Report (GitHub Pages)

Looker Studio 相当の CHAOSS 4象限ダッシュボード（`mart_oss_quadrant`）を、静的 HTML / CSS / JS で再現した GitHub Pages 用レポートです。

## ローカル確認方法

```bash
python3 -m http.server -d site 8000
```

ブラウザで `http://localhost:8000` を開きます。

## 実データ（BigQuery スナップショット）への差し替え手順

`site/data/mart_oss_quadrant.json` は現在 `sample_snapshot` です。実データに差し替える場合は、以下の形式で JSON を出力して上書きしてください。

```json
{
  "meta": {
    "source": "bigquery_export",
    "generated_at": "2026-12-30T23:00:00Z"
  },
  "rows": [
    {
      "target_date": "2026-12-29",
      "repo_name": "owner/repo",
      "primary_language": "TypeScript",
      "topics_display": "cli, ai-agent",
      "repo_age_days": 5,
      "daily_stars": 384,
      "daily_forks": 42,
      "daily_issues": 12,
      "daily_prs": 18,
      "attention_velocity": 0.985,
      "engagement_depth": 0.942,
      "quadrant_segment": "Hyper-Growth",
      "is_suspicious_star_surge": false,
      "is_bot_generated_prs": false,
      "is_newborn_buzz": true
    }
  ]
}
```

## GitHub Pages 有効化・日次自動更新手順

1. リポジトリの **Settings → Pages** を開く
2. **Source** を **GitHub Actions** に設定する
3. `main` ブランチへ `site/**` の変更をマージすると、`.github/workflows/deploy-pages.yml` が自動デプロイする
4. 日次自動更新（毎日 `04:00 UTC` / `13:00 JST`）を実データ（BigQuery）に切り替える場合は、**Settings → Secrets and variables → Actions → Variables** に以下を設定する（未設定時はサンプルスナップショットへ自動フォールバックし、リポジトリへの自動コミットは行わない）:
   - `GCP_PROJECT_ID`（必須）
   - `GCP_WIF_PROVIDER`（必須: Workload Identity Federation プロバイダ名）
   - `GCP_SERVICE_ACCOUNT`（必須: BigQuery 読取権限を持つサービスアカウント）
   - `GCP_DATASET_PREFIX`（任意: 既定 `octopulse`）
   - `PAGES_EXPORT_DAYS`（任意: 既定 `14`）
