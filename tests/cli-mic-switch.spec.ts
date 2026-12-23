import { test, expect, type Page } from "@playwright/test";
import macosDefaultSettings from "./fixtures/settings-macos-defaults.json" with { type: "json" };

// Intent: a microphone switched with `handy mic <name>` while the settings
// window is open shows in that window right away, not after a restart.
//
// The page runs the real frontend against a stand-in for the Rust backend.
// The fixture is the settings_store.json a fresh macOS build writes on first
// launch; device names are the ones macOS reports for those devices.

interface InputDevice {
  index: string;
  name: string;
  is_default: boolean;
}

const BUILT_IN_MIC: InputDevice = {
  index: "0",
  name: "MacBook Pro Microphone",
  is_default: true,
};
const USB_MIC: InputDevice = {
  index: "1",
  name: "Yeti Stereo Microphone",
  is_default: false,
};
const AIRPODS: InputDevice = {
  index: "2",
  name: "AirPods Pro",
  is_default: false,
};

declare global {
  interface Window {
    standInBackend: {
      connectInputDevice: (device: InputDevice) => void;
      switchMicrophoneFromCli: (name: string) => void;
    };
  }
}

async function openSettingsWindow(
  page: Page,
  selectedMicrophone: string,
  inputDevices: InputDevice[],
) {
  const settings = {
    ...macosDefaultSettings,
    onboarding_completed: true,
    selected_microphone: selectedMicrophone,
  };
  await page.addInitScript(
    ({ settings, inputDevices }) => {
      const state = { settings, inputDevices };
      const callbacks = new Map<number, (event: unknown) => void>();
      const listeners = new Map<string, number[]>();
      let nextCallbackId = 1;

      // Commands the General page needs answered; any other resolves to null.
      const commands: Record<string, (args: any) => unknown> = {
        get_app_settings: () => state.settings,
        get_default_settings: () => state.settings,
        get_available_microphones: () => state.inputDevices,
        get_available_output_devices: () => [
          { index: "0", name: "MacBook Pro Speakers", is_default: true },
        ],
        get_available_models: () => [],
        get_current_model: () => state.settings.selected_model,
        check_custom_sounds: () => ({ start: false, stop: false }),
        // Matching the last-seen version keeps the What's New dialog closed.
        "plugin:app|version": () => state.settings.whats_new_last_seen_version,
        "plugin:macos-permissions|check_accessibility_permission": () => true,
        "plugin:macos-permissions|check_microphone_permission": () => true,
        "plugin:event|listen": ({ event, handler }) => {
          listeners.set(event, [...(listeners.get(event) ?? []), handler]);
          return handler;
        },
        "plugin:event|unlisten": ({ event, eventId }) => {
          listeners.set(
            event,
            (listeners.get(event) ?? []).filter((id) => id !== eventId),
          );
          return null;
        },
      };

      (window as any).__TAURI_INTERNALS__ = {
        invoke: async (cmd: string, args: unknown) =>
          commands[cmd] ? commands[cmd](args) : null,
        transformCallback: (callback: (event: unknown) => void) => {
          const id = nextCallbackId++;
          callbacks.set(id, callback);
          return id;
        },
        unregisterCallback: (id: number) => callbacks.delete(id),
        metadata: {
          currentWindow: { label: "main" },
          currentWebview: { windowLabel: "main", label: "main" },
        },
      };
      (window as any).__TAURI_EVENT_PLUGIN_INTERNALS__ = {
        unregisterListener: () => {},
      };
      (window as any).__TAURI_OS_PLUGIN_INTERNALS__ = {
        platform: "macos",
        os_type: "macos",
        family: "unix",
        version: "15.5",
        arch: "aarch64",
        exe_extension: "",
        eol: "\n",
      };

      window.standInBackend = {
        connectInputDevice: (device) => {
          state.inputDevices = [...state.inputDevices, device];
        },
        // What control.rs does for `handy mic <name>`: persist the choice,
        // then emit settings-changed to the window.
        switchMicrophoneFromCli: (name) => {
          state.settings = { ...state.settings, selected_microphone: name };
          for (const id of listeners.get("settings-changed") ?? []) {
            callbacks.get(id)?.({
              event: "settings-changed",
              id,
              payload: { setting: "selected_microphone", value: name },
            });
          }
        },
      };
    },
    { settings, inputDevices },
  );
  await page.goto("/");
}

const microphoneDropdown = (page: Page, name: string) =>
  page.getByRole("button", { name, exact: true });

test.describe("microphone switched from the command line", () => {
  test("shows in the open settings window", async ({ page }) => {
    await openSettingsWindow(page, BUILT_IN_MIC.name, [BUILT_IN_MIC, USB_MIC]);
    await expect(microphoneDropdown(page, BUILT_IN_MIC.name)).toBeVisible();

    await page.evaluate(
      (name) => window.standInBackend.switchMicrophoneFromCli(name),
      USB_MIC.name,
    );

    await expect(microphoneDropdown(page, USB_MIC.name)).toBeVisible();
    await expect(microphoneDropdown(page, BUILT_IN_MIC.name)).toHaveCount(0);
  });

  test("shows a device connected after the window listed devices", async ({
    page,
  }) => {
    await openSettingsWindow(page, BUILT_IN_MIC.name, [BUILT_IN_MIC]);
    await expect(microphoneDropdown(page, BUILT_IN_MIC.name)).toBeVisible();

    await page.evaluate((device) => {
      window.standInBackend.connectInputDevice(device);
      window.standInBackend.switchMicrophoneFromCli(device.name);
    }, AIRPODS);

    await expect(microphoneDropdown(page, AIRPODS.name)).toBeVisible();
    await expect(microphoneDropdown(page, BUILT_IN_MIC.name)).toHaveCount(0);
  });
});
