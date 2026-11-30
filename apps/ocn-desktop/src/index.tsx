/* @refresh reload */
import { render } from "solid-js/web";
import "./i18n";
import "./theme";
import App from "./App";
import "./index.css";

const root = document.getElementById("root")!;
render(() => <App />, root);

// The window is created hidden (tauri.conf.json `visible: false`) so the
// empty native frame never shows while the page loads: the first frame
// the user sees is the loading screen. Its native background is set to
// the theme's app colour first, so the frame between `show` and the
// first paint (if any) is the same colour as the page. The Rust side
// shows it anyway after a few seconds should this call never happen.
// Outside the shell (tests, a plain browser) there is no window to show.
const shellWindow = window.__TAURI__?.window?.getCurrentWindow();
if (shellWindow) {
  void (async () => {
    // Read after the render: the theme is applied by an effect.
    await Promise.resolve();
    const appBackground = getComputedStyle(document.documentElement).getPropertyValue("--bg-app").trim();
    // A refused colour is no reason to keep the window hidden.
    await shellWindow.setBackgroundColor(appBackground).catch(() => {});
    await shellWindow.show();
  })().catch(() => {});
}
