import run from "./runner";
import { toErrorData } from "@sidequest/core";

// Bridge messages from the main thread to the runner's default export.
// Expects a message shaped like: { jobData, config }
self.onmessage = async (e: any) => {
  const data = (e?.data ?? {}) as { jobData: unknown; config: unknown };
  try {
    // @ts-expect-error rely on runtime validation within runner
    const result = await run({ jobData: data.jobData, config: data.config });
    // @ts-ignore - postMessage is available in worker global scope
    self.postMessage(result);
  } catch (error) {
    // Normalize error payload to a JobResult-like object
    const payload = { __is_job_transition__: true, type: "failed" as const, error: toErrorData(error as Error) };
    // @ts-ignore - postMessage is available in worker global scope
    self.postMessage(payload);
  }
};
