import { Show, createSignal, onCleanup, onMount } from "solid-js";
import { cmd, errorCode, errorMessage, type IdentityDto } from "../bindings";
import { avatarImageSize, pickAvatarImage } from "../avatar";
import type { Crop } from "../avatarCrop";
import AvatarCropModal, { type CropSource } from "../components/AvatarCropModal";
import { NO_PICTURE, ownSource, pictureIn, usePicture } from "../pictures";
import AppLockSettings from "../components/AppLockSettings";
import Avatar from "../components/Avatar";
import MnemonicPanel from "../components/MnemonicPanel";
import MyQrModal from "../components/MyQrModal";
import { exportErrorCopy, profileErrorCopy, shortHex, suggestedBackupPath } from "../mapping";
import { NICKNAME_MAX, nickname, selfName, selfProfile } from "../profile";
import { t } from "../i18n";

const FIELD =
  "w-full rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2.5 font-mono text-[12px] leading-relaxed text-[var(--text-primary)] outline-none focus:border-[var(--accent)]";

const PRIMARY_BTN =
  "cursor-pointer rounded-[10px] bg-[var(--accent)] px-4 py-2.5 text-[13.5px] font-semibold text-[var(--accent-text)] disabled:cursor-not-allowed disabled:opacity-50";

const QUIET_BTN =
  "cursor-pointer rounded-[10px] border border-[var(--border-strong)] bg-[var(--bg-surface)] px-3.5 py-2 text-[12.5px] font-semibold text-[var(--text-primary)] hover:border-[var(--accent)] disabled:cursor-not-allowed disabled:opacity-50";

const LINK_BTN = "cursor-pointer text-[11.5px] font-medium text-[var(--accent)] hover:underline";

// The own name sits bare beside the picture: an underline only while it
// is being edited.
const NAME_FIELD =
  "min-w-0 border-b-2 border-transparent bg-transparent px-0.5 py-1 text-[22px] font-semibold text-[var(--text-primary)] outline-none placeholder:text-[var(--text-muted)] focus:border-[var(--accent)] disabled:opacity-60";

export default function Me(props: {
  userId: string | null;
  onBackupConfirmed: () => void;
  onProfileChanged: (identity: IdentityDto) => void;
}) {
  const userId = () => props.userId;
  const [idExpanded, setIdExpanded] = createSignal(false);
  const [idCopied, setIdCopied] = createSignal(false);
  const [cardOpen, setCardOpen] = createSignal(false);
  const [nickDraft, setNickDraft] = createSignal(nickname() ?? "");
  const [nickNote, setNickNote] = createSignal("");
  const [avatarBusy, setAvatarBusy] = createSignal(false);
  const [avatarNote, setAvatarNote] = createSignal("");
  // The picture being cropped; its object URL lives as long as the dialog.
  const [cropSource, setCropSource] = createSignal<CropSource | null>(null);
  const closeCrop = () => {
    const source = cropSource();
    if (source) URL.revokeObjectURL(source.url);
    setCropSource(null);
  };
  onCleanup(() => {
    const source = cropSource();
    if (source) URL.revokeObjectURL(source.url);
  });
  // Full backup by default: the scope the app had before there was a choice.
  // Both suggested names share one timestamp, so "is this still the
  // suggestion?" compares like with like after the clock moves on.
  const suggestedAt = new Date();
  const [withHistory, setWithHistory] = createSignal(true);
  const [outPath, setOutPath] = createSignal(suggestedBackupPath(true, suggestedAt));
  const [busy, setBusy] = createSignal(false);
  const [exportStatus, setExportStatus] = createSignal("");
  const [exportError, setExportError] = createSignal("");

  const [profileBusy, setProfileBusy] = createSignal(false);
  // Whether a picture is set: known only once the shell answered, so the
  // reset button appears after the first read (and after every save).
  const [hasPicture, setHasPicture] = createSignal(false);
  onMount(() => {
    cmd.ownPicture()
      .then((picture) => setHasPicture(picture !== null))
      .catch(() => {});
  });
  const ownUrl = usePicture(() =>
    userId() === null ? NO_PICTURE : ownSource(selfProfile()?.updatedAtMs ?? null),
  );

  /** Saved on Enter or on leaving the field; an unchanged name saves nothing. */
  const saveNickname = async () => {
    setNickNote("");
    const next = nickDraft().trim().slice(0, NICKNAME_MAX);
    if (next === (nickname() ?? "")) {
      setNickDraft(nickname() ?? "");
      return;
    }
    setProfileBusy(true);
    try {
      // Both fields come from one call (spec §7): the picture travels along unchanged.
      const identity = await cmd.setOwnProfile(next || null, await cmd.ownPicture());
      props.onProfileChanged(identity);
      setNickNote(t("me.nickname.saved"));
      setNickDraft(identity.nickname ?? "");
    } catch (err) {
      setNickNote(profileErrorCopy(errorCode(err), errorMessage(err)));
      setNickDraft(nickname() ?? "");
    } finally {
      setProfileBusy(false);
    }
  };

  const copyUserId = async () => {
    const id = userId();
    if (!id || !navigator.clipboard) return;
    try {
      await navigator.clipboard.writeText(id);
      setIdCopied(true);
      window.setTimeout(() => setIdCopied(false), 2000);
    } catch {
      // A refused write is not a copy: the button keeps its normal label.
    }
  };

  const onAvatarFile = async (e: Event) => {
    const input = e.currentTarget as HTMLInputElement;
    const file = input.files?.[0];
    // So picking the same file again fires `change` again.
    input.value = "";
    if (!file || !userId()) return;
    setAvatarNote("");
    setAvatarBusy(true);
    let size: { width: number; height: number };
    try {
      size = await avatarImageSize(file);
    } catch (err) {
      console.warn("avatar picture not decoded:", err);
      setAvatarNote(t("me.avatar.unreadable"));
      setAvatarBusy(false);
      return;
    }
    // The picture opens in a crop preview; nothing is stored until Use.
    setCropSource({ file, url: URL.createObjectURL(file), ...size });
    setAvatarBusy(false);
  };

  /** Use in the crop preview: the square it shows becomes the avatar. */
  const useCrop = async (crop: Crop) => {
    const source = cropSource();
    if (!source) return;
    const file = source.file;
    closeCrop();
    setAvatarNote("");
    setAvatarBusy(true);
    let blob: Blob | null;
    try {
      blob = await pickAvatarImage(file, crop);
    } catch (err) {
      console.warn("avatar picture not decoded:", err);
      setAvatarNote(t("me.avatar.unreadable"));
      setAvatarBusy(false);
      return;
    }
    if (blob === null) {
      setAvatarNote(t("me.avatar.tooLarge"));
      setAvatarBusy(false);
      return;
    }
    try {
      const identity = await cmd.setOwnProfile(nickname(), await pictureIn(blob));
      props.onProfileChanged(identity);
      setHasPicture(true);
    } catch (err) {
      setAvatarNote(profileErrorCopy(errorCode(err), errorMessage(err)));
    } finally {
      setAvatarBusy(false);
    }
  };

  const resetAvatar = async () => {
    setAvatarNote("");
    try {
      props.onProfileChanged(await cmd.setOwnProfile(nickname(), null));
      setHasPicture(false);
    } catch (err) {
      setAvatarNote(profileErrorCopy(errorCode(err), errorMessage(err)));
    }
  };

  /** The suggested name follows the scope; a path the user edited is kept. */
  const chooseScope = (history: boolean) => {
    const previous = suggestedBackupPath(!history, suggestedAt);
    if (outPath().trim() === previous) {
      setOutPath(suggestedBackupPath(history, suggestedAt));
    }
    setWithHistory(history);
  };

  /** The native save panel, offered the bare file name of the field; cancelling leaves the field alone. */
  const chooseBackupLocation = async () => {
    const bare = outPath().trim().split("/").pop() ?? "";
    const fileName = bare || suggestedBackupPath(withHistory(), suggestedAt).split("/").pop()!;
    try {
      const picked = await cmd.pickBackupLocation(fileName);
      if (picked) setOutPath(picked);
    } catch (err) {
      // The panel itself failed (plugin missing or denied): typing the path still works.
      console.warn("backup location panel unavailable:", errorMessage(err));
    }
  };

  const exportBackup = async () => {
    const path = outPath().trim();
    if (path.startsWith("~") && !path.startsWith("~/")) {
      setExportStatus("");
      setExportError(t("me.badPath"));
      return;
    }
    try {
      setBusy(true);
      setExportError("");
      setExportStatus("");
      const exported = await cmd.exportBackup(path, withHistory());
      setExportStatus(t("me.exportOk", { bytes: exported.bytes, path: exported.path }));
    } catch (e) {
      setExportError(exportErrorCopy(errorCode(e), errorMessage(e)));
    } finally {
      setBusy(false);
    }
  };

  return (
    <main class="flex flex-1 flex-col gap-6 overflow-y-auto bg-[var(--bg-app)] px-9 py-7">
      <div>
        <h1 class="text-xl font-semibold tracking-tight">{t("me.title")}</h1>
      </div>

      <section
        data-testid="me-profile"
        class="flex flex-col gap-4 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5"
      >
        <div class="flex items-center gap-5">
          {/* The picture is the picker: no extra "upload" button. */}
          <label
            class={`flex-shrink-0 ${avatarBusy() ? "cursor-wait opacity-60" : "cursor-pointer"}`}
            title={t("me.avatar.change")}
          >
            <Avatar id={userId() ?? "self"} name={selfName()} size={72} round pictureUrl={ownUrl()} />
            <input
              type="file"
              accept="image/*"
              data-testid="avatar-input"
              disabled={avatarBusy()}
              onChange={(e) => void onAvatarFile(e)}
              class="hidden"
            />
          </label>
          <div class="flex min-w-0 flex-1 flex-col gap-3">
            <div class="flex items-center gap-2.5">
              <input
                type="text"
                data-testid="nickname-input"
                aria-label={t("me.nicknameLabel")}
                placeholder={t("me.defaultNickname")}
                value={nickDraft()}
                disabled={profileBusy()}
                onInput={(e) => setNickDraft(e.currentTarget.value)}
                onBlur={saveNickname}
                onKeyDown={(e) => {
                  if (e.key === "Enter") saveNickname();
                }}
                class={`${NAME_FIELD} max-w-[320px]`}
              />
              <Show when={nickNote()}>
                <span class="truncate text-[11.5px] text-[var(--text-secondary)]">{nickNote()}</span>
              </Show>
            </div>
            <div data-testid="profile-actions" class="flex flex-wrap items-center gap-4">
              <button type="button" data-testid="show-my-card" onClick={() => setCardOpen(true)} class={PRIMARY_BTN}>
                {t("me.showCard")}
              </button>
              <Show when={hasPicture()}>
                <button type="button" data-testid="avatar-reset" onClick={() => void resetAvatar()} class={LINK_BTN}>
                  {t("me.avatar.reset")}
                </button>
              </Show>
            </div>
          </div>
        </div>
        <Show when={avatarNote()}>
          <div data-testid="avatar-note" class="text-[12px] text-[var(--warning)]">
            {avatarNote()}
          </div>
        </Show>

        <div class="flex flex-col gap-1.5">
          <span class="text-[12px] text-[var(--text-secondary)]">{t("me.userIdLabel")}</span>
          <div class="flex flex-wrap items-center gap-2">
            <span class="rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 font-mono text-[14px] font-semibold tracking-wide text-[var(--text-primary)]">
              {userId() ? shortHex(userId()!) : t("me.loading")}
            </span>
            <button type="button" data-testid="copy-user-id" onClick={() => void copyUserId()} class={QUIET_BTN}>
              {idCopied() ? t("me.userIdCopied") : t("drawer.copy")}
            </button>
            <button
              type="button"
              data-testid="user-id-toggle"
              onClick={() => setIdExpanded(!idExpanded())}
              class={LINK_BTN}
            >
              {idExpanded() ? t("me.userIdCollapse") : t("me.userIdExpand")}
            </button>
          </div>
          <Show when={idExpanded() && userId()}>
            <div
              data-testid="full-user-id"
              class="break-all rounded-[10px] border border-[var(--border)] bg-[var(--bg-surface)] px-3 py-2 font-mono text-[11px] leading-relaxed text-[var(--text-secondary)]"
            >
              {userId()}
            </div>
          </Show>
        </div>
      </section>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <span class="text-[14.5px] font-semibold">{t("me.mnemonic")}</span>
        <MnemonicPanel onBackupConfirmed={props.onBackupConfirmed} />
      </section>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <span class="text-[14.5px] font-semibold">{t("me.backupTitle")}</span>
        <p class="text-[12.5px] leading-relaxed text-[var(--text-secondary)]">
          {t("me.backupDesc")} <span class="text-[var(--warning)]">{t("me.backupWarn")}</span>
        </p>
        <div class="flex flex-col gap-2">
          <span class="text-[12px] text-[var(--text-secondary)]">{t("me.scopeTitle")}</span>
          <label class="flex cursor-pointer items-center gap-2 text-[12.5px]">
            <input
              type="radio"
              name="backup-scope"
              value="full"
              checked={withHistory()}
              onChange={() => chooseScope(true)}
            />
            <span>
              {t("me.scope.full")}
              <span class="text-[var(--text-secondary)]"> — {t("me.scope.fullDesc")}</span>
            </span>
          </label>
          <label class="flex cursor-pointer items-center gap-2 text-[12.5px]">
            <input
              type="radio"
              name="backup-scope"
              value="lite"
              checked={!withHistory()}
              onChange={() => chooseScope(false)}
            />
            <span>
              {t("me.scope.lite")}
              <span class="text-[var(--text-secondary)]"> — {t("me.scope.liteDesc")}</span>
            </span>
          </label>
          <Show when={!withHistory()}>
            <p class="text-[12px] text-[var(--warning)]">{t("me.scope.liteNote")}</p>
          </Show>
          <p class="text-[12px] text-[var(--text-secondary)]">{t("me.scope.ageNote")}</p>
        </div>
        <div class="flex gap-2">
          <input
            type="text"
            data-testid="backup-path"
            value={outPath()}
            onInput={(e) => setOutPath(e.currentTarget.value)}
            class={FIELD}
          />
          <button
            type="button"
            data-testid="backup-pick-location"
            onClick={() => void chooseBackupLocation()}
            class={`${QUIET_BTN} flex-shrink-0`}
          >
            {t("me.pickLocation")}
          </button>
        </div>
        <div>
          <button
            type="button"
            disabled={busy() || outPath().trim() === ""}
            onClick={() => void exportBackup()}
            class={PRIMARY_BTN}
          >
            {busy() ? t("me.exporting") : t("me.exportBtn")}
          </button>
        </div>
        <Show when={exportStatus()}>
          <div class="text-[12px] text-[var(--success)]">{exportStatus()}</div>
        </Show>
        <Show when={exportError()}>
          <div class="text-[12px] text-[var(--danger)]">{exportError()}</div>
        </Show>
      </section>

      <section class="flex flex-col gap-3.5 rounded-[14px] border border-[var(--border)] bg-[var(--bg-panel)] p-5">
        <span class="text-[14.5px] font-semibold">{t("me.lock.title")}</span>
        <AppLockSettings />
      </section>

      <MyQrModal open={cardOpen()} onClose={() => setCardOpen(false)} />
      <AvatarCropModal source={cropSource()} onCancel={closeCrop} onUse={(crop) => void useCrop(crop)} />
    </main>
  );
}
