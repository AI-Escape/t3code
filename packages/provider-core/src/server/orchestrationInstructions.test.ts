import { assert, describe, it } from "@effect/vitest";

import {
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  T3_CODE_ORCHESTRATION_INSTRUCTIONS,
  t3AcpPromptWithInstructions,
  t3OrchestrationPrompt,
  t3OrchestrationSystemPrompt,
} from "./orchestrationInstructions.ts";

describe("T3 device instructions", () => {
  it("reach OpenCode and Cursor only when the session holds device access", () => {
    assert.include(t3OrchestrationSystemPrompt(true, true), T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.notInclude(t3OrchestrationSystemPrompt(true, false), "## T3 Code devices");
    assert.isUndefined(t3OrchestrationSystemPrompt(false, true));

    const firstRun = (hasDeviceTools: boolean) =>
      t3OrchestrationPrompt({
        prompt: "Check the login screen.",
        hasT3Mcp: true,
        hasDeviceTools,
        orchestrationDelivered: false,
        deviceInstructionsDelivered: false,
      });
    assert.include(firstRun(true), T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.notInclude(firstRun(false), "## T3 Code devices");

    const laterRun = (deviceInstructionsDelivered: boolean) =>
      t3OrchestrationPrompt({
        prompt: "Check the login screen.",
        hasT3Mcp: true,
        hasDeviceTools: true,
        orchestrationDelivered: true,
        deviceInstructionsDelivered,
      });
    assert.include(laterRun(false), T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.notInclude(laterRun(false), T3_CODE_ORCHESTRATION_INSTRUCTIONS.trim());
    assert.equal(laterRun(true), "Check the login screen.");

    // A provider's own guidance reaches a conversation that already had the rest.
    const providerRun = (providerInstructionsDelivered: boolean) =>
      t3OrchestrationPrompt({
        prompt: "Check the login screen.",
        hasT3Mcp: true,
        hasDeviceTools: false,
        orchestrationDelivered: true,
        deviceInstructionsDelivered: false,
        providerInstructions: "Mark awaited shells.",
        providerInstructionsDelivered,
      });
    assert.include(providerRun(false), "Mark awaited shells.");
    assert.notInclude(providerRun(false), T3_CODE_ORCHESTRATION_INSTRUCTIONS.trim());
    assert.equal(providerRun(true), "Check the login screen.");
  });

  it("reach ACP agents again when device access changes mid-thread", () => {
    const state = { interactionMode: "default", hasT3Mcp: true, hasDeviceTools: false } as const;
    const withDevices = t3AcpPromptWithInstructions({
      prompt: "Check the login screen.",
      state: { ...state, hasDeviceTools: true },
      previousState: state,
    });
    assert.include(withDevices, T3_CODE_DEVICE_TOOL_INSTRUCTIONS);
    assert.equal(
      t3AcpPromptWithInstructions({ prompt: "Again.", state, previousState: state }),
      "Again.",
    );
    assert.notInclude(t3AcpPromptWithInstructions({ prompt: "Hi.", state }), "## T3 Code devices");
    const withProxy = t3AcpPromptWithInstructions({
      prompt: "Render a chart.",
      state: { ...state, toolExposure: "deferred-proxy" },
    });
    assert.include(withProxy, "including `delegate_task`");
    assert.include(withProxy, "tool_call({ name, arguments })");
    assert.notInclude(t3AcpPromptWithInstructions({ prompt: "Hi.", state }), "tool_call(");
  });

  it("omits colliding default-mode nudges on ACP and cleanly enters/exits Plan mode", () => {
    const defaultWithMcp = {
      interactionMode: "default",
      hasT3Mcp: true,
      hasDeviceTools: false,
    } as const;
    const defaultNoMcp = {
      interactionMode: "default",
      hasT3Mcp: false,
      hasDeviceTools: false,
    } as const;
    const planWithMcp = {
      interactionMode: "plan",
      hasT3Mcp: true,
      hasDeviceTools: false,
    } as const;

    const firstDefault = t3AcpPromptWithInstructions({ prompt: "Fix bug.", state: defaultWithMcp });
    assert.include(firstDefault, "## T3 Code interaction mode: Default");
    assert.notInclude(firstDefault, "reasonable assumptions");
    assert.notInclude(firstDefault, "materially change the result");
    assert.include(firstDefault, "## T3 Code orchestration");

    const plainDefault = t3AcpPromptWithInstructions({
      prompt: "Plain prompt.",
      state: defaultNoMcp,
    });
    assert.include(plainDefault, "<t3_code_instructions>");
    assert.include(plainDefault, "## T3 Code interaction mode: Default");
    assert.notInclude(plainDefault, "reasonable assumptions");

    const enteringPlan = t3AcpPromptWithInstructions({
      prompt: "Plan it.",
      state: planWithMcp,
      previousState: defaultWithMcp,
    });
    assert.include(enteringPlan, "## T3 Code interaction mode: Plan");

    const leavingPlan = t3AcpPromptWithInstructions({
      prompt: "Build it.",
      state: defaultWithMcp,
      previousState: planWithMcp,
    });
    assert.include(leavingPlan, "## T3 Code interaction mode: Default");
    assert.include(leavingPlan, "Plan mode is no longer active");
    assert.notInclude(leavingPlan, "reasonable assumptions");
  });
});
