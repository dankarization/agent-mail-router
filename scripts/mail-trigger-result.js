// Code Mode adapter fragment, inserted after the existing exec call.
// Keep the command, trigger state, instructions and model configuration unchanged.
const details = result?.details ?? result?.result?.details ?? result?.result ?? result;
if (!details || typeof details !== "object")
  throw new Error("mail_trigger_exec_contract_missing");
if (details.timedOut === true || details.noOutputTimedOut === true ||
    ["overall-timeout", "no-output-timeout"].includes(details.failureKind) ||
    ["overall-timeout", "no-output-timeout"].includes(details.exitReason))
  throw new Error("mail_trigger_exec_timeout; inspect durable queue before retry");
if (details.status === "running")
  throw new Error("mail_trigger_exec_incomplete; reconcile process before retry");
if (result?.isError || details.status === "failed" || details.exitSignal != null)
  throw new Error("mail_trigger_exec_failed; inspect durable queue before retry");
const code = details.exitCode ?? details.exit_code ?? result?.exitCode;
if (typeof code !== "number" || !Number.isInteger(code))
  throw new Error("mail_trigger_exec_exit_missing");
const output = details.aggregated ?? details.stdout ?? details.output ?? result?.aggregated ??
  result?.content?.find(x => x.type === "text")?.text;
if (code !== 0) {
  // Never echo arbitrary stdout, error text, paths, mail or account identifiers.
  let suffix = "";
  if (typeof output === "string" && output.length <= 65536) {
    try {
      const diagnostic = JSON.parse(output);
      const phases = new Set(["initializing", "ledger_init", "store_init", "bootstrap",
        "error_dispatch", "poll", "ingest", "routing", "batch", "delivery",
        "context_reconcile", "reconcile_result", "gateway_rpc", "command_result",
        "delivery_intent", "delivery_effect", "delivery_receipt", "seen", "work",
        "result", "finalizing"]);
      const codes = new Set(["runtime_deadline", "mail_runtime_failed", "command_failed",
        "command_failed_or_timeout", "context_reconcile_failed", "mail_snapshot_failed",
        "delivery_budget_exhausted", "context_history_invalid"]);
      if (diagnostic?.status === "error") {
        if (phases.has(diagnostic.phase)) suffix += ";phase=" + diagnostic.phase;
        if (codes.has(diagnostic.error)) suffix += ";code=" + diagnostic.error;
      }
    } catch { /* Unstructured output supplies no diagnostic authority. */ }
  }
  throw new Error("mail_trigger_exec_exit_" + code + suffix);
}
if (typeof output !== "string")
  throw new Error("mail_trigger_exec_output_missing");
