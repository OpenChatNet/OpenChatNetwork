import { createSignal } from "solid-js";
export default function App() {
  const [page, setPage] = createSignal<"chats">("chats");
  return <main class="h-screen w-screen bg-[var(--bg)] text-[var(--text)]">
    <h1 class="p-4 text-lg">OCN</h1>
    <p data-testid="boot">{page()}</p>
  </main>;
}
