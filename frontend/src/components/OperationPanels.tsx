import { DeletePreview } from "./DeletePreview";
import { DiffView } from "./DiffView";
import { RecordTable } from "./RecordTable";
import type {
  ExecutionResult,
  LinkedRecordRef,
  OperationPreview,
  SchemaExecutionResult,
} from "../types";

// Result and preview panels shared by the standalone approval page and the
// inline MCP Apps approval card.

export function ResultPanel({ result }: { result: ExecutionResult }) {
  const stats = [
    { label: "Created", value: result.created_record_ids?.length ?? 0, tone: "created" },
    { label: "Updated", value: result.updated_record_ids?.length ?? 0, tone: "updated" },
    { label: "Deleted", value: result.deleted_record_ids?.length ?? 0, tone: "deleted" },
    { label: "Batches", value: result.completed_batches, tone: "neutral" },
  ];

  return (
    <section className="preview-card">
      <h2>Result</h2>
      <div className="result-grid">
        {stats.map((stat) => {
          const toned = stat.tone !== "neutral" && stat.value > 0;
          return (
            <div className="result-stat" key={stat.label}>
              <div className={`stat-value${toned ? ` is-${stat.tone}` : ""}`}>
                {stat.value.toLocaleString()}
              </div>
              <div className="stat-label">{stat.label}</div>
            </div>
          );
        })}
      </div>
      {typeof result.failed_batch === "number" ? (
        <p className="error-text">Batch {result.failed_batch + 1} did not complete.</p>
      ) : null}
    </section>
  );
}

export function SchemaResultPanel({ result }: { result: SchemaExecutionResult }) {
  const stats = [
    { label: "Tables created", value: result.created_table_ids?.length ?? 0, tone: "created" },
    { label: "Fields created", value: result.created_field_ids?.length ?? 0, tone: "created" },
    { label: "Tables updated", value: result.updated_table_ids?.length ?? 0, tone: "updated" },
    { label: "Fields updated", value: result.updated_field_ids?.length ?? 0, tone: "updated" },
  ];

  return (
    <section className="preview-card">
      <h2>Result</h2>
      <div className="result-grid">
        {stats.map((stat) => {
          const toned = stat.value > 0;
          return (
            <div className="result-stat" key={stat.label}>
              <div className={`stat-value${toned ? ` is-${stat.tone}` : ""}`}>
                {stat.value.toLocaleString()}
              </div>
              <div className="stat-label">{stat.label}</div>
            </div>
          );
        })}
      </div>
      {typeof result.failed_operation === "number" ? (
        <p className="error-text">Operation {result.failed_operation + 1} did not complete.</p>
      ) : null}
    </section>
  );
}

export function OperationSection({
  operation,
  baseId,
  linked,
}: {
  operation: OperationPreview;
  baseId?: string;
  linked?: Record<string, LinkedRecordRef>;
}) {
  if (operation.type === "create_records") {
    return <RecordTable operation={operation} baseId={baseId} linked={linked} />;
  }
  if (operation.type === "delete_records") {
    return <DeletePreview operation={operation} baseId={baseId} linked={linked} />;
  }
  return <DiffView operation={operation} baseId={baseId} linked={linked} />;
}
