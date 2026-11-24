import { createEffect, createSignal } from "solid-js";

export type Locale = "zh-CN" | "en";
export type LocalePref = "auto" | Locale;

const STORAGE_KEY = "ocn.locale";

export function detectSystemLocale(): Locale {
  if (typeof navigator === "undefined") return "zh-CN";
  const lang = (navigator.language || navigator.languages?.[0] || "zh-CN").toLowerCase();
  return lang.startsWith("zh") ? "zh-CN" : "en";
}

function loadLocalePref(): LocalePref {
  try {
    const saved = localStorage.getItem(STORAGE_KEY);
    if (saved === "auto" || saved === "zh-CN" || saved === "en") return saved;
  } catch {
    // Ignore storage errors in restricted environments.
  }
  return "auto";
}

const [localePref, setLocalePrefSignal] = createSignal<LocalePref>(loadLocalePref());

export function getLocalePref(): LocalePref {
  return localePref();
}

export function setLocalePref(pref: LocalePref): void {
  setLocalePrefSignal(pref);
  try {
    localStorage.setItem(STORAGE_KEY, pref);
  } catch {
    // Ignore storage errors.
  }
}

export function effectiveLocale(): Locale {
  const pref = localePref();
  return pref === "auto" ? detectSystemLocale() : pref;
}

if (typeof document !== "undefined") {
  createEffect(() => {
    document.documentElement.lang = effectiveLocale();
  });
}

const ZH: Record<string, string> = {
  // App & Loading
  "app.starting": "正在启动本地加密服务...",
  "app.welcome": "欢迎使用 OCN",
  "app.welcomeDesc": "您的加密密钥仅保存在本机钥匙串中，不上传任何服务器。",
  "app.keychainUnavailable": "身份凭证不可用",
  "app.serviceInterrupted": "后台服务已中断",
  "app.keychainLostDesc": "本机钥匙串中未找到身份凭证，但检测到历史数据。请解锁系统钥匙串后重试，或通过助记词 / 备份文件恢复。",
  "app.serviceFatalDesc": "后台加密服务意外停止（{reason}）。您可以通过助记词或备份文件恢复会话。",
  "app.retryUnlock": "已解锁钥匙串，重试",

  // Onboarding / Recovery tabs
  "auth.tabCreate": "创建新身份",
  "auth.tabRestore": "助记词恢复",
  "auth.tabBackup": "备份文件恢复",
  "auth.createDesc": "首次使用将为您生成独立的加密身份和 24 个助记词，请务必离线抄写保存。",
  "auth.createBtn": "创建新身份（生成 24 词助记词）",
  "auth.mnemonicOnceWarn": "助记词仅此一次展示：请离线抄写并妥善保存，关闭后将无法再次查看。",
  "auth.mnemonicConfirm": "我已离线抄写并妥善保存这 24 个助记词，明白丢失后无法找回",
  "auth.enterApp": "进入 OCN",
  "auth.restoreLabel": "输入 24 词助记词（空格分隔；仅恢复身份密钥，不含历史聊天记录）",
  "auth.restoreBtn": "使用助记词恢复身份",
  "auth.backupLabel": "导入加密备份文件（需同时输入对应身份的 24 词助记词以解密）",
  "auth.backupMnemonicPlaceholder": "对应身份的 24 词助记词",
  "auth.backupPathPlaceholder": "备份文件完整路径 (.ocnbk)",
  "auth.error.identityMismatch": "助记词与本地数据不匹配：请核对该设备最初使用的 24 词助记词，或改用之前导出的加密备份文件恢复。本地数据未被改动。",
  "auth.error.badMnemonic": "助记词格式不正确：请核对是否为 24 个单词、以空格分隔。",
  "auth.error.backupImportFailed": "无法从这个备份文件恢复：请确认文件路径正确，且输入的是导出该备份时所用身份的 24 词助记词。",
  "auth.backupFileKind": "OCN 备份文件",
  "auth.error.generic": "操作未完成，请重试。",
  "auth.chooseFile": "选择文件",
  "auth.importBtn": "导入备份并恢复",

  // NavBar
  "nav.meCard": "我的身份与备份",
  "nav.chats": "会话",
  "nav.contacts": "联系人与名片",
  "nav.relays": "中继网络",
  "nav.me": "身份与备份",
  "nav.settings": "外观与语言设置",

  // StatusDot
  "status.unknown": "后台服务状态未知",
  "status.connected": "已连接",
  "status.offline": "未连中继",
  "status.unstable": "链路不稳",
  "status.down": "连接异常",
  "status.tooltip": "{label}；已连接中继 {count} 个{err}（点击查看中继状态）",
  "status.lastError": "；最近错误: {err}",
  "status.aria": "查看中继网络状态",
  "status.times": "{n} 次",

  // Chats & Sidebar
  "chats.title": "会话",
  "chats.contactsTitle": "联系人",
  "chats.addContact": "添加联系人",
  "chats.searchPlaceholder": "搜索联系人昵称或会话...",
  "chats.pendingSection": "等待对方接受",
  "chats.activeSection": "已建立会话",
  "chats.pendingBadge": "等待接受",
  "chats.pendingPreview": "邀请已发送 · 等待对方上线接受",
  "chats.encryptedPreview": "端到端加密单聊",
  "chats.emptyHint": "选择一个会话，或添加新联系人开始私密聊天",
  "chats.e2eeBadge": "端到端加密",
  "chats.sessionId": "会话指纹",
  "chats.myQrTooltip": "出示我的身份名片",
  "chats.detailsTooltip": "联系人详情与安全指纹",
  "chats.pendingBannerTitle": "等待对方接受邀请",
  "chats.pendingBannerDesc": "已发送加密连接邀请，对方在约 10 分钟内上线即可自动建立会话。",
  "chats.resendBtn": "重新发送邀请",
  "chats.resending": "重发中...",
  "chats.resentOk": "已重新发送邀请，请等待对方上线接受",
  "chats.resentNone": "当前没有可重发的有效邀请",
  "chats.e2eeBanner": "消息全程端到端加密 · 仅双方设备可解密阅读",
  "chats.inputPlaceholder": "输入消息…（Enter 发送，Shift+Enter 换行）",
  "chats.send": "发送",
  "chats.emojiTooltip": "插入表情",
  "chats.today": "今天",
  "chats.yesterday": "昨天",
  "chats.meAvatar": "我",
  "chats.peerAvatar": "对",
  "chats.acksTooltip": "对方设备已确认送达",

  // Contact Info Drawer
  "drawer.title": "联系人详情",
  "drawer.remarkLabel": "联系人备注名",
  "drawer.remarkPlaceholder": "输入便于识别的备注名...",
  "drawer.save": "保存",
  "drawer.saved": "已保存",
  "drawer.statusOnline": "● 端到端加密 · 多中继可达",
  "drawer.statusPending": "● 等待对方接受邀请",
  "drawer.fingerprintLabel": "会话安全指纹",
  "drawer.fingerprintHint": "可与对方线下核对此指纹，确认通信未被篡改。",
  "drawer.copy": "复制",
  "drawer.copied": "已复制",

  // GapBar
  "gap.notice": "检测到部分离线消息尚未同步（可能由网络切换或离线导致）",
  "gap.resolving": "同步中...",
  "gap.resolve": "立即补齐消息",

  // Delivery states
  "state.0": "发送中",
  "state.1": "已发出",
  "state.2": "多节点已存",
  "state.4": "已送达",
  "state.0.tip": "正在加密并发送至中继节点",
  "state.1.tip": "已由主中继节点接收缓存",
  "state.2.tip": "已冗余存储于多个中继节点，离线不丢消息",
  "state.4.tip": "对方设备已解密并确认收到",

  // Contacts page
  "contacts.title": "联系人",
  "contacts.subtitle": "分享您的身份名片，或导入对方的名片建立端到端加密单聊；邀请发出后约 10 分钟内有效。",
  "contacts.myCard": "我的身份名片",
  "contacts.signedBadge": "已签名 · 防篡改",
  "contacts.generating": "正在生成身份名片...",
  "contacts.copyCard": "复制名片内容",
  "contacts.copiedCard": "已复制到剪贴板",
  "contacts.addTitle": "添加联系人",
  "contacts.addPlaceholder": "粘贴对方分享的身份名片文本...",
  "contacts.addBtn": "导入名片并添加联系人",
  "contacts.importFile": "从文件导入",
  "contacts.addSuccess": "已发送加密邀请，对方在约 10 分钟内上线即可自动建立会话（{id}）",
  "contacts.pendingTitle": "待对方接受的邀请",
  "contacts.manualResend": "手动重发邀请",
  "contacts.noPending": "暂无待接受的邀请",
  "contacts.pendingItemHint": "等待对方上线接受（过期后需重新导入名片）",
  "contacts.ttlExpired": "已过期",
  "contacts.ttlMinutes": "{min} 分钟后过期",
  "contacts.resendAttempted": "已尝试重发邀请 {n} 次",

  // Relays page
  "relays.title": "中继网络",
  "relays.subtitle": "消息经由多个盲化中继节点加密转发，中继节点无法查看任何聊天内容。",
  "relays.measureAll": "测试全部延迟",
  "relays.measuring": "测速中...",
  "relays.measureOk": "已完成全部中继延迟测试",
  "relays.measurePartial": "测速完成，{n} 个中继无响应",
  "relays.keepOneError": "至少需要保留 1 个可用中继节点，否则将无法收发消息",
  "relays.colRole": "角色",
  "relays.colNode": "节点指纹",
  "relays.colRtt": "延迟",
  "relays.colStatus": "状态",
  "relays.colAction": "操作",
  "relays.rolePrimary": "主中继",
  "relays.roleBackup": "备用中继",
  "relays.unnamed": "未命名节点",
  "relays.untested": "未测",
  "relays.available": "● 可用",
  "relays.blocked": "已屏蔽",
  "relays.unblock": "解除屏蔽",
  "relays.block": "屏蔽节点",
  "relays.keepOneTip": "至少保留 1 个可用中继",
  "relays.empty": "暂无已发现的中继节点",

  // Me page
  "me.title": "身份与备份",
  "me.subtitle": "您的加密身份完全由本机掌控，密钥仅存于系统钥匙串中。",
  "me.credTitle": "当前身份凭证",
  "me.loading": "正在读取身份信息...",
  "me.userIdLabel": "我的用户指纹（UserID）",
  "me.keyStorage": "私钥存储位置",
  "me.keyStorageVal": "本机系统钥匙串",
  "me.e2ee": "端到端加密协议",
  "me.e2eeVal": "MLS 群组/单聊端到端加密",
  "me.mnemonic": "助记词备份",
  "me.mnemonicVal": "仅创建身份时一次性展示",
  "me.backupTitle": "加密备份",
  "me.backupDesc": "导出包含加密会话状态、联系人列表与聊天记录的归档文件（.ocnbk）。",
  "me.backupWarn": "注意：恢复备份时必须同时输入 24 词助记词解密；仅凭助记词无法找回历史聊天记录。",
  "me.exportBtn": "导出加密备份",
  "me.exporting": "导出中...",
  "me.exportOk": "已成功导出加密备份（{bytes} 字节）",
  "me.exportBusy": "已有备份任务正在进行，请稍后重试",
  "me.badPath": "路径无法解析：请输入绝对路径（以 / 开头）或 ~/ 开头的路径",

  // Settings modal
  "settings.title": "外观与语言",
  "settings.language": "界面语言",
  "settings.langAuto": "跟随系统",
  "settings.langZh": "简体中文",
  "settings.langEn": "English",
  "settings.theme": "外观主题",
  "settings.themeDark": "深色模式",
  "settings.themeLight": "浅色模式",
  "settings.accent": "强调色",
  "settings.close": "完成",

  // MyQr modal
  "qrModal.title": "我的身份名片",
  "qrModal.desc": "将名片发送给好友，对方导入后即可与您建立端到端加密聊天。",
};

const EN: Record<string, string> = {
  "app.starting": "Starting local encrypted service...",
  "app.welcome": "Welcome to OCN",
  "app.welcomeDesc": "Your encryption keys stay strictly in this device's keychain and are never uploaded.",
  "app.keychainUnavailable": "Identity Credentials Unavailable",
  "app.serviceInterrupted": "Background Service Stopped",
  "app.keychainLostDesc": "Identity credentials were not found in your keychain, though local data exists. Unlock your keychain and retry, or recover with your mnemonic or backup file.",
  "app.serviceFatalDesc": "The background encryption service stopped unexpectedly ({reason}). You can recover your session with your mnemonic or backup file.",
  "app.retryUnlock": "Keychain Unlocked, Retry",

  "auth.tabCreate": "New Identity",
  "auth.tabRestore": "Recovery Phrase",
  "auth.tabBackup": "Restore Backup",
  "auth.createDesc": "Create a fresh encrypted identity with a 24-word recovery phrase stored only on this device.",
  "auth.createBtn": "Create Identity (24-Word Phrase)",
  "auth.mnemonicOnceWarn": "Shown once only: write these 24 words down offline. They cannot be viewed again after closing.",
  "auth.mnemonicConfirm": "I have written down and safely stored all 24 words offline",
  "auth.enterApp": "Enter OCN",
  "auth.restoreLabel": "Enter your 24-word recovery phrase (space-separated; restores identity keys only, not chat history)",
  "auth.restoreBtn": "Restore Identity",
  "auth.backupLabel": "Import encrypted backup (.ocnbk) — requires the matching 24-word phrase to decrypt",
  "auth.backupMnemonicPlaceholder": "Matching 24-word recovery phrase",
  "auth.backupPathPlaceholder": "Full path to backup file (.ocnbk)",
  "auth.error.identityMismatch": "The recovery phrase does not match the data on this device. Check the 24 words this device was first set up with, or restore from a previously exported encrypted backup. Your local data was not changed.",
  "auth.error.badMnemonic": "The recovery phrase is not valid: check that it has 24 words separated by spaces.",
  "auth.error.backupImportFailed": "This backup could not be restored: check that the file path is correct and that the phrase is the 24 words of the identity that exported it.",
  "auth.backupFileKind": "OCN backup",
  "auth.error.generic": "The operation did not complete. Please try again.",
  "auth.chooseFile": "Choose File",
  "auth.importBtn": "Import Backup & Restore",

  "nav.meCard": "Identity & Backup",
  "nav.chats": "Chats",
  "nav.contacts": "Contacts & Cards",
  "nav.relays": "Relay Network",
  "nav.me": "Identity & Backup",
  "nav.settings": "Appearance & Language",

  "status.unknown": "Service status unknown",
  "status.connected": "Connected",
  "status.offline": "No Relays",
  "status.unstable": "Unstable",
  "status.down": "Disconnected",
  "status.tooltip": "{label}; {count} relay(s) connected{err} (click to inspect)",
  "status.lastError": "; last error: {err}",
  "status.aria": "View relay network status",
  "status.times": "{n}x",

  "chats.title": "Chats",
  "chats.contactsTitle": "Contacts",
  "chats.addContact": "Add Contact",
  "chats.searchPlaceholder": "Search contacts or chats...",
  "chats.pendingSection": "Pending Acceptance",
  "chats.activeSection": "Active Chats",
  "chats.pendingBadge": "Pending",
  "chats.pendingPreview": "Invite sent · Waiting for peer to accept",
  "chats.encryptedPreview": "End-to-end encrypted chat",
  "chats.emptyHint": "Select a chat, or add a new contact to start messaging privately",
  "chats.e2eeBadge": "E2E Encrypted",
  "chats.sessionId": "Session Fingerprint",
  "chats.myQrTooltip": "Show My Identity Card",
  "chats.detailsTooltip": "Contact Details & Fingerprint",
  "chats.pendingBannerTitle": "Waiting for Peer to Accept",
  "chats.pendingBannerDesc": "Your encrypted invite has been sent. Once the peer comes online within ~10 minutes, the chat will connect automatically.",
  "chats.resendBtn": "Resend Invite",
  "chats.resending": "Resending...",
  "chats.resentOk": "Invite resent. Waiting for peer to come online.",
  "chats.resentNone": "No active pending invites to resend.",
  "chats.e2eeBanner": "End-to-end encrypted · Only you and your contact can read these messages",
  "chats.inputPlaceholder": "Type a message... (Enter to send, Shift+Enter for new line)",
  "chats.send": "Send",
  "chats.emojiTooltip": "Insert Emoji",
  "chats.today": "Today",
  "chats.yesterday": "Yesterday",
  "chats.meAvatar": "Me",
  "chats.peerAvatar": "P",
  "chats.acksTooltip": "Delivered to peer device",

  "drawer.title": "Contact Details",
  "drawer.remarkLabel": "Contact Nickname",
  "drawer.remarkPlaceholder": "Set a friendly nickname...",
  "drawer.save": "Save",
  "drawer.saved": "Saved",
  "drawer.statusOnline": "● E2E Encrypted · Multi-Relay Reachable",
  "drawer.statusPending": "● Waiting for Invite Acceptance",
  "drawer.fingerprintLabel": "Session Security Fingerprint",
  "drawer.fingerprintHint": "Compare this fingerprint out-of-band with your contact to verify end-to-end security.",
  "drawer.copy": "Copy",
  "drawer.copied": "Copied",

  "gap.notice": "Some offline messages have not synced yet (due to offline time or relay rotation)",
  "gap.resolving": "Syncing...",
  "gap.resolve": "Sync Missing Messages",

  "state.0": "Sending",
  "state.1": "Sent",
  "state.2": "Replicated",
  "state.4": "Delivered",
  "state.0.tip": "Encrypting and sending to relays",
  "state.1.tip": "Cached by primary relay",
  "state.2.tip": "Stored redundantly across multiple relays",
  "state.4.tip": "Decrypted and confirmed by peer device",

  "contacts.title": "Contacts",
  "contacts.subtitle": "Share your identity card or import a friend's card to start an end-to-end encrypted chat. Invites remain valid for ~10 minutes.",
  "contacts.myCard": "My Identity Card",
  "contacts.signedBadge": "Signed · Tamper-Proof",
  "contacts.generating": "Generating identity card...",
  "contacts.copyCard": "Copy Card Text",
  "contacts.copiedCard": "Copied to Clipboard",
  "contacts.addTitle": "Add Contact",
  "contacts.addPlaceholder": "Paste your friend's identity card hex text...",
  "contacts.addBtn": "Import Card & Add Contact",
  "contacts.importFile": "Import from File",
  "contacts.addSuccess": "Encrypted invite sent. Chat will activate once your contact comes online within ~10 min ({id}).",
  "contacts.pendingTitle": "Pending Invites",
  "contacts.manualResend": "Resend Invites",
  "contacts.noPending": "No pending invites",
  "contacts.pendingItemHint": "Waiting for peer to come online (re-import card if expired)",
  "contacts.ttlExpired": "Expired",
  "contacts.ttlMinutes": "Expires in {min}m",
  "contacts.resendAttempted": "Resend attempted {n} time(s)",

  "relays.title": "Relay Network",
  "relays.subtitle": "Messages travel through multiple blind relays with end-to-end encryption. Relays can never read your messages.",
  "relays.measureAll": "Test All Latency",
  "relays.measuring": "Testing...",
  "relays.measureOk": "Latency test completed for all relays",
  "relays.measurePartial": "Done, {n} relay(s) unreachable",
  "relays.keepOneError": "At least 1 active relay must remain enabled to send and receive messages.",
  "relays.colRole": "Role",
  "relays.colNode": "Relay Fingerprint",
  "relays.colRtt": "Latency",
  "relays.colStatus": "Status",
  "relays.colAction": "Action",
  "relays.rolePrimary": "Primary",
  "relays.roleBackup": "Backup",
  "relays.unnamed": "Unnamed Relay",
  "relays.untested": "Untested",
  "relays.available": "● Online",
  "relays.blocked": "Blocked",
  "relays.unblock": "Unblock",
  "relays.block": "Block",
  "relays.keepOneTip": "Keep at least 1 active relay",
  "relays.empty": "No relays discovered yet",

  "me.title": "Identity & Backup",
  "me.subtitle": "You own your encrypted identity. Private keys live strictly inside your OS keychain.",
  "me.credTitle": "Identity Credentials",
  "me.loading": "Loading identity...",
  "me.userIdLabel": "My User Fingerprint (UserID)",
  "me.keyStorage": "Key Storage",
  "me.keyStorageVal": "OS Keychain (Local Only)",
  "me.e2ee": "Encryption",
  "me.e2eeVal": "MLS End-to-End Encryption",
  "me.mnemonic": "Recovery Phrase",
  "me.mnemonicVal": "Shown once at creation",
  "me.backupTitle": "Encrypted Backup",
  "me.backupDesc": "Export an encrypted archive (.ocnbk) containing your sessions, contacts, and message history.",
  "me.backupWarn": "Note: Restoring a backup requires your 24-word recovery phrase. The phrase alone does not restore message history.",
  "me.exportBtn": "Export Encrypted Backup",
  "me.exporting": "Exporting...",
  "me.exportOk": "Encrypted backup exported ({bytes} bytes)",
  "me.exportBusy": "Another backup is already in progress. Please try again shortly.",
  "me.badPath": "Invalid path: please enter an absolute path (starting with /) or ~/...",

  "settings.title": "Appearance & Language",
  "settings.language": "Language",
  "settings.langAuto": "Follow System",
  "settings.langZh": "简体中文",
  "settings.langEn": "English",
  "settings.theme": "Theme",
  "settings.themeDark": "Dark",
  "settings.themeLight": "Light",
  "settings.accent": "Accent Color",
  "settings.close": "Done",

  "qrModal.title": "My Identity Card",
  "qrModal.desc": "Share this card with a friend so they can connect with you over end-to-end encrypted chat.",
};

/** Keys defined for one locale (used by the dictionary parity test). */
export function dictionaryKeys(locale: Locale): string[] {
  return Object.keys(locale === "en" ? EN : ZH);
}

export function t(key: string, vars?: Record<string, string | number>): string {
  const dict = effectiveLocale() === "en" ? EN : ZH;
  let text = dict[key] ?? ZH[key] ?? key;
  if (vars) {
    for (const [k, v] of Object.entries(vars)) {
      text = text.replaceAll(`{${k}}`, String(v));
    }
  }
  return text;
}
