import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const REPORTS = path.join(ROOT, 'reports');

const manifest = JSON.parse(fs.readFileSync(path.join(ROOT, 'data_lake', 'manifests', 'manifest_BATCH-20261230-001.json'), 'utf8'));
const analytics = JSON.parse(fs.readFileSync(path.join(REPORTS, 'analytics_outputs.json'), 'utf8'));
const drills = JSON.parse(fs.readFileSync(path.join(REPORTS, 'failure_drills_evidence.json'), 'utf8'));
const scorecard = analytics.queries.Q10_dq_and_freshness_scorecard.rows[0];

const mdTable = (rows, cols) => {
  if (!rows || rows.length === 0) return '_No rows_';
  const header = `| ${cols.join(' | ')} |`;
  const sep = `| ${cols.map(() => '---').join(' | ')} |`;
  const body = rows.map((r) => `| ${cols.map((c) => (r[c] === null || r[c] === undefined ? '' : String(r[c]))).join(' | ')} |`).join('\n');
  return [header, sep, body].join('\n');
};

const lines = [
  '# CityPulse — Day 09 GCP Data Engineering Hackathon Evidence Report',
  '',
  `**Generated:** ${new Date().toISOString()}  `,
  `**Batch ID:** \`${manifest.batch_id}\` | **Synthetic Data Only:** \`true\` | **No Real PII:** \`true\``,
  '',
  '## 1. Deployed vs. Local Simulation Matrix',
  '',
  '| Layer | Production GCP Artifact | Local Executed Simulation |',
  '| --- | --- | --- |',
  '| Batch Landing | Cloud Storage (`gcp/terraform/main.tf`) | `data_lake/raw/`, `quarantine/`, `curated/` + SHA-256 manifest |',
  '| Streaming | Pub/Sub topics + DLQ (`gcp/terraform/main.tf`) | Topic/DLQ simulation in `src/run_pipeline.mjs` |',
  '| Processing | Dataflow / Apache Beam (`gcp/dataflow_pipeline.py`) | Contract validators + 5-min windowing (`src/lib/validators.mjs`) |',
  '| Warehouse | BigQuery DDL & SQL (`sql/bigquery/`) | SQLite (`node:sqlite`) raw / refined / mart (`warehouse/citypulse.sqlite`) |',
  '| Transformation | Dataform SQLX models & assertions (`gcp/dataform/`) | Idempotent upsert & deterministic lifecycle reconstruction |',
  '| Orchestration | Cloud Workflows (`gcp/workflows/pipeline_workflow.yaml`) | `npm run all` reproducible pipeline runner |',
  '| Monitoring & DQ | Cloud Logging/Monitoring alert design | `mart_dq_scorecard` + `processing_runs` audit table |',
  '| Security / IAM | Least-privilege Service Accounts + Secret Manager | Read-only analytics RBAC verification (`iam_least_privilege_simulation`) |',
  '',
  '## 2. Raw Landing Manifest (Mission A)',
  '',
  mdTable(manifest.objects.map((o) => ({
    source: o.source,
    records: o.record_count,
    mb: (o.bytes / 1024 / 1024).toFixed(2),
    sha256: o.sha256_checksum.slice(0, 16) + '...',
    state: o.processing_state,
  })), ['source', 'records', 'mb', 'sha256', 'state']),
  '',
  '## 3. Data Quality & Reconciliation Scorecard (Mission E)',
  '',
  '| Metric | Value |',
  '| --- | --- |',
  `| Accepted Events | ${scorecard.accepted_events} |`,
  `| Rejected / Quarantined Events | ${scorecard.rejected_events} |`,
  `| Duplicate Events Filtered | ${scorecard.duplicate_events} |`,
  `| Late GPS Events (> 10 min) | ${scorecard.late_events} |`,
  `| Impossible Trip Lifecycle Sequences | ${scorecard.impossible_lifecycle_trips} |`,
  `| Reconciled Paid Trips | ${scorecard.reconciled_paid} |`,
  `| Unpaid Trips | ${scorecard.unpaid_trips} |`,
  `| Partially Paid Trips | ${scorecard.partial_payments} |`,
  `| Overpaid Trips | ${scorecard.overpaid_trips} |`,
  `| Duplicate Payments | ${scorecard.duplicate_payments} (${scorecard.duplicate_payment_pct}%) |`,
  `| Orphan Payments | ${scorecard.orphan_payments} (${scorecard.orphan_payment_pct}%) |`,
  `| Unreconciled Amount % | ${scorecard.unreconciled_amount_pct}% |`,
  `| **Reconciliation Gate Status** | **${scorecard.reconciliation_gate_status}** |`,
  `| **Trusted Revenue Mart Published** | **${scorecard.trusted_revenue_published === 1 ? 'YES' : 'NO (BLOCKED)'}** |`,
  '',
  '## 4. Analytical Outputs Summary (Mission F — 10/8 Required)',
  '',
  '### Q2: Average Pickup Wait Time & Trip Duration by Zone',
  mdTable(analytics.queries.Q2_avg_wait_and_duration_by_zone.rows, ['pickup_zone', 'total_trips', 'avg_pickup_wait_min', 'avg_trip_duration_min', 'avg_completed_fare']),
  '',
  '### Q7: GPS Event Freshness & Late-Arrival Distribution',
  mdTable(analytics.queries.Q7_gps_freshness_and_late_distribution.rows, ['business_date', 'total_valid_pings', 'late_pings_gt_10m', 'late_pct', 'avg_lag_sec', 'max_lag_sec']),
  '',
  '### Q9: Demand / Supply Imbalance by Zone',
  mdTable(analytics.queries.Q9_demand_supply_imbalance_by_zone.rows, ['zone', 'demand_trips', 'active_vehicles', 'demand_to_vehicle_ratio', 'supply_status']),
  '',
  'Full JSON outputs for all 10 analytical queries are saved in `reports/analytics_outputs.json`.',
  '',
  '## 5. Governance, IAM & Cost Optimization (Mission G)',
  '',
  `- **IAM Least-Privilege Simulation Verdict:** \`${analytics.iam_least_privilege_simulation.verdict}\``,
  `  - Analytics role can read approved mart (\`mart_revenue_daily_trusted\`): \`${analytics.iam_least_privilege_simulation.can_read_approved_mart}\``,
  `  - Analytics role can modify raw layer (\`raw_trips\`): \`${analytics.iam_least_privilege_simulation.can_modify_raw_layer}\``,
  `- **GPS Partition-Filtered Scan Reduction:** \`${analytics.cost_optimization.gps_scan_reduction_pct}%\` (${analytics.cost_optimization.gps_full_scan_rows} full rows vs. ${analytics.cost_optimization.gps_partition_filtered_rows} single-day rows)`,
  `- **Trips Partition + Cluster Scan Reduction:** \`${analytics.cost_optimization.trips_scan_reduction_pct}%\` (${analytics.cost_optimization.trips_full_scan_rows} full rows vs. ${analytics.cost_optimization.trips_partition_plus_cluster_rows} single-day/zone rows)`,
  '',
  '## 6. Failure-Injection & Recovery Drills (6/5 Required)',
  '',
  `**Summary:** ${drills.passed}/${drills.total_drills} drills PASSED`,
  '',
  mdTable(drills.drills.map((d) => ({
    id: d.id,
    name: d.name,
    status: d.status,
    key_evidence: JSON.stringify(d.evidence).slice(0, 120) + (JSON.stringify(d.evidence).length > 120 ? '...' : ''),
  })), ['id', 'name', 'status', 'key_evidence']),
  '',
];

fs.writeFileSync(path.join(REPORTS, 'EVIDENCE_REPORT.md'), lines.join('\n'), 'utf8');
console.log('Generated reports/EVIDENCE_REPORT.md');
