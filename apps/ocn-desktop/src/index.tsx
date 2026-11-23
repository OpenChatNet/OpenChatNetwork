/* @refresh reload */
import { render } from "solid-js/web";
import "./i18n";
import "./theme";
import App from "./App";
import "./index.css";

render(() => <App />, document.getElementById("root")!);
