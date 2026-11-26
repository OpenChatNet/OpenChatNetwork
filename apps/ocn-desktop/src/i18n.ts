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
  "auth.mnemonicOnceWarn": "请离线抄写这 24 个词并妥善保存。之后可在「身份与备份」中通过系统认证再次查看或导出，但手边没有副本时不要依赖它。",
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
  "auth.importOldHint": "恢复较早的备份后，备份之后的消息可能已无法取回。",
  // Creation page (V1.1-A §7.1, §7.2)
  "auth.writtenBtn": "我已抄写，进入 OCN",
  "auth.laterBtn": "稍后备份",
  "auth.exportPhraseBtn": "导出助记词文件…",
  "auth.exportPhraseOk": "助记词已导出到：{path}。请尽快挪到安全的地方，避免留在云盘同步目录。",
  "auth.cloudHint": "避免保存到会自动同步到云盘的目录；建议存离线 U 盘或打印后删除文件；不要和 .ocnbk 加密备份放在同一个目录。",
  "auth.protectionOn": "已开启防截屏：截图和录屏拍不到这 24 个词。",
  "auth.protectionOff": "未能开启防截屏：截图和录屏可能拍到这 24 个词，请在无人处抄写。",
  "auth.creationConcealed": "助记词已收起，可在「身份与备份」中通过系统认证再次查看或导出。",
  "auth.authReasonExport": "导出助记词前需确认是您本人",
  // Authentication unavailable, by reason (§3.4)
  "auth.unavailable.unsupported": "这台设备暂不支持系统身份认证，无法解锁或查看助记词。",
  "auth.unavailable.no_passcode": "这台电脑没有设置登录密码，无法进行系统认证。请在系统设置中设置密码后重试。",
  "auth.unavailable.locked_out": "系统认证因多次失败被暂时停用，请稍后再试。",
  "auth.unavailable.unknown": "现在无法进行系统认证，请稍后重试。",
  // Lock screen (§4.5)
  "lock.title": "OCN 已锁定",
  "lock.desc": "离开一段时间后应用会自动锁定。解锁需要通过系统认证（指纹或登录密码）。",
  "lock.unlockBtn": "解锁",
  "lock.retryBtn": "重试解锁",

  // NavBar
  "nav.meCard": "我的身份与备份",
  "nav.chats": "会话",
  "nav.contacts": "联系人与名片",
  "nav.relays": "中继网络",
  "nav.me": "身份与备份",
  "nav.settings": "外观与语言设置",
  "nav.lockNow": "立即锁定",
  "nav.backupDot": "尚未确认已备份助记词",

  // StatusDot
  "status.unknown": "后台服务状态未知",
  "status.connected": "已连接",
  "status.offline": "未连中继",
  "status.searching": "查找中继…",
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
  "chats.resend.failed": "重新发送失败，请重试。",
  "chats.expiredBadge": "已过期",
  "chats.resendExpiredHint": "邀请已过期，已停止重发；对方此时才接受，可能收不到邀请。可以移除后重新添加联系人。",
  "chats.removeBtn": "移除",
  "chats.removeConfirmText": "移除后这个邀请不再显示，也不会再重发。确定移除吗？",
  "chats.removeConfirmBtn": "移除",
  "chats.removeCancel": "取消",
  "chats.remove.notPending": "这个邀请已不在待加入列表里，列表已刷新。",
  "chats.remove.failed": "移除失败，请重试。",
  "chats.e2eeBanner": "消息全程端到端加密 · 仅双方设备可解密阅读",
  "chats.inputPlaceholder": "输入消息…（Enter 发送，Shift+Enter 换行）",
  "chats.send": "发送",
  "chats.emojiTooltip": "插入表情",
  "chats.timeToday": "{time}",
  "chats.timeYesterday": "昨天 {time}",
  "chats.yesterday": "昨天",
  "chats.timeEarlier": "{month}月{day}日 {time}",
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
  "gap.notice": "部分消息可能缺失：有中继已不再保留这个会话的一段时间的消息（离线较久，或恢复了较早的备份）。经其他中继收到的消息不受影响。",
  "gap.resolving": "同步中...",
  "gap.resolve": "重新同步",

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
  "relays.keepOneError": "至少需要保留 1 个可用中继节点，否则将无法收发消息",
  "relays.colRole": "角色",
  "relays.colNode": "节点指纹",
  "relays.colRtt": "延迟",
  "relays.colStatus": "状态",
  "relays.colAction": "操作",
  "relays.rolePrimary": "主中继",
  "relays.roleBackup": "备用中继",
  "relays.unnamed": "未命名节点",
  "relays.connected": "● 已连接",
  "relays.disconnected": "未连接",
  "relays.blocked": "已屏蔽",
  "relays.unblock": "解除屏蔽",
  "relays.block": "屏蔽节点",
  "relays.keepOneTip": "至少保留 1 个可用中继",
  "relays.connect": "连接网络",
  "relays.search": "重新查找",
  "relays.searching": "正在查找中继…",
  "relays.noneFound": "没有找到中继，30 秒后自动重试",
  "relays.summary": "找到 {total} 个中继，{linked} 个已连接",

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
  "me.backupTitle": "加密备份",
  "me.backupDesc": "导出加密归档文件（.ocnbk），内容按下面的选择。",
  "me.scopeTitle": "备份内容",
  "me.scope.full": "完整备份",
  "me.scope.fullDesc": "联系人和全部聊天记录",
  "me.scope.lite": "轻量备份",
  "me.scope.liteDesc": "只有联系人和加密会话，不含聊天记录",
  "me.scope.liteNote": "轻量备份恢复后，之前的聊天记录不会回来。",
  "me.scope.ageNote": "备份放得太久（约 90 天以上）再恢复，里面的旧会话可能收不到消息。",
  "me.backupWarn": "注意：恢复备份时必须同时输入 24 词助记词解密；仅凭助记词无法找回历史聊天记录。",
  "me.exportBtn": "导出加密备份",
  "me.exporting": "导出中...",
  "me.exportOk": "已导出到：{path}（{bytes} 字节）",
  "me.exportTooMany": "同名备份已有 99 份，请换一个文件名。",
  "me.exportFailed": "导出未完成，请重试。",
  "me.exportBusy": "已有备份任务正在进行，请稍后重试",
  "me.badPath": "路径无法解析：请输入绝对路径（以 / 开头）或 ~/ 开头的路径",
  // Recovery phrase panel (V1.1-A §5, §6, §7.3, §7.4)
  "me.mnemonicVal": "可随时查看，查看前需通过系统认证",
  "me.revealBtn": "查看助记词",
  "me.authReasonReveal": "查看助记词前需确认是您本人",
  "me.exportPhraseBtn": "导出助记词文件…",
  "me.showWords": "显示",
  "me.hideBtn": "收起",
  "me.secondsLeft": "{seconds} 秒后自动收起",
  "me.concealed.deadline": "助记词已自动收起。",
  "me.concealed.user": "已收起。",
  "me.concealed.lock": "已锁定，助记词已收起。",
  "me.backupState.unconfirmed": "尚未确认已备份",
  "me.backupState.confirmed": "已确认备份",
  "me.backupState.hint": "抄写完后，输入其中两个词确认一下。",
  "me.confirmBtn": "确认已抄写",
  "me.spot.title": "抽查两个词",
  "me.spot.desc": "请输入第 {a} 个和第 {b} 个词（不分大小写）。",
  "me.spot.label": "第 {n} 个词",
  "me.spot.submit": "提交",
  "me.spot.cancel": "取消",
  "me.spot.ok": "已确认备份。",
  "me.spot.authReason": "继续确认备份前需确认是您本人",
  // App lock setting (§8.3)
  "me.lock.title": "应用锁",
  "me.lock.desc": "离开一段时间后自动锁定，解锁需通过系统认证。更改此设置需再次认证。",
  "me.lock.off": "不锁定",
  "me.lock.minutes": "{minutes} 分钟",
  "me.lock.saved": "已保存。",
  "me.lock.authReason": "更改应用锁设置前需确认是您本人",
  "me.lock.authReasonUnlock": "解锁 OCN 前需确认是您本人",
  // Typed guard errors (§9.3)
  "guard.error.auth_failed": "系统认证没有完成，请重试。",
  "guard.error.protection_unavailable": "无法开启防截屏，未显示助记词。",
  "guard.error.spot_check_failed": "两个词不正确，请对照您的副本再试一次。",
  "guard.error.export_failed": "助记词文件没有写入，请换一个位置再试。",
  "guard.error.settings": "设置没有保存下来，请重试。",
  "guard.error.invalid_path": "请选择一个完整的保存路径。",
  "guard.error.keychain_locked": "系统钥匙串已锁定，请先解锁后重试。",
  "guard.error.keychain_unavailable": "暂时读不到助记词，请稍后重试。",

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
  "auth.mnemonicOnceWarn": "Write these 24 words down offline and keep them safe. You can view or export them again under Identity & Backup after confirming it is you, but do not rely on that alone.",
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
  "auth.importOldHint": "After restoring an older backup, messages sent after that backup may be impossible to retrieve.",
  // Creation page (V1.1-A §7.1, §7.2)
  "auth.writtenBtn": "I Wrote It Down, Enter OCN",
  "auth.laterBtn": "Back Up Later",
  "auth.exportPhraseBtn": "Export Phrase File…",
  "auth.exportPhraseOk": "Phrase exported to: {path}. Move it somewhere safe soon, and out of any cloud-synced folder.",
  "auth.cloudHint": "Avoid folders that sync to a cloud drive. An offline USB stick is safer, or print it and delete the file. Do not keep it in the same folder as your .ocnbk backup.",
  "auth.protectionOn": "Screenshot protection is on: screenshots and recordings cannot capture these 24 words.",
  "auth.protectionOff": "Screenshot protection could not be turned on: screenshots and recordings may capture these 24 words. Write them down in private.",
  "auth.creationConcealed": "The phrase was put away. You can view or export it again under Identity & Backup after confirming it is you.",
  "auth.authReasonExport": "Confirm it is you before exporting the recovery phrase",
  // Authentication unavailable, by reason (§3.4)
  "auth.unavailable.unsupported": "This device does not support system authentication, so OCN cannot unlock or show the phrase here.",
  "auth.unavailable.no_passcode": "This computer has no login password, so system authentication cannot run. Set a password in System Settings and retry.",
  "auth.unavailable.locked_out": "System authentication is paused after too many failed attempts. Try again in a moment.",
  "auth.unavailable.unknown": "System authentication is not available right now. Try again in a moment.",
  // Lock screen (§4.5)
  "lock.title": "OCN Is Locked",
  "lock.desc": "OCN locks itself after a while without input. Unlocking confirms it is you (Touch ID or your login password).",
  "lock.unlockBtn": "Unlock",
  "lock.retryBtn": "Retry Unlock",

  "nav.meCard": "Identity & Backup",
  "nav.chats": "Chats",
  "nav.contacts": "Contacts & Cards",
  "nav.relays": "Relay Network",
  "nav.me": "Identity & Backup",
  "nav.settings": "Appearance & Language",
  "nav.lockNow": "Lock Now",
  "nav.backupDot": "Recovery phrase backup not confirmed",

  "status.unknown": "Service status unknown",
  "status.connected": "Connected",
  "status.offline": "No Relays",
  "status.searching": "Searching…",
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
  "chats.resend.failed": "Could not resend the invite. Please try again.",
  "chats.expiredBadge": "Expired",
  "chats.resendExpiredHint": "This invite has expired and is no longer being resent, so the peer may not receive it. Remove it and add the contact again.",
  "chats.removeBtn": "Remove",
  "chats.removeConfirmText": "This invite will no longer be listed or resent. Remove it?",
  "chats.removeConfirmBtn": "Remove",
  "chats.removeCancel": "Cancel",
  "chats.remove.notPending": "This invite is no longer pending. The list has been refreshed.",
  "chats.remove.failed": "Could not remove the invite. Please try again.",
  "chats.e2eeBanner": "End-to-end encrypted · Only you and your contact can read these messages",
  "chats.inputPlaceholder": "Type a message... (Enter to send, Shift+Enter for new line)",
  "chats.send": "Send",
  "chats.emojiTooltip": "Insert Emoji",
  "chats.timeToday": "{time}",
  "chats.timeYesterday": "Yesterday {time}",
  "chats.yesterday": "Yesterday",
  "chats.timeEarlier": "{monthEn} {day}, {time}",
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

  "gap.notice": "Some messages may be missing: a relay no longer keeps part of this conversation's history (a long time offline, or an older backup was restored). Messages received through another relay are not affected.",
  "gap.resolving": "Syncing...",
  "gap.resolve": "Sync again",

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
  "relays.keepOneError": "At least 1 active relay must remain enabled to send and receive messages.",
  "relays.colRole": "Role",
  "relays.colNode": "Relay Fingerprint",
  "relays.colRtt": "Latency",
  "relays.colStatus": "Status",
  "relays.colAction": "Action",
  "relays.rolePrimary": "Primary",
  "relays.roleBackup": "Backup",
  "relays.unnamed": "Unnamed Relay",
  "relays.connected": "● Online",
  "relays.disconnected": "Offline",
  "relays.blocked": "Blocked",
  "relays.unblock": "Unblock",
  "relays.block": "Block",
  "relays.keepOneTip": "Keep at least 1 active relay",
  "relays.connect": "Connect",
  "relays.search": "Search again",
  "relays.searching": "Searching for relays…",
  "relays.noneFound": "No relay found; trying again in 30 s",
  "relays.summary": "{linked} of {total} relays connected",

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
  "me.backupTitle": "Encrypted Backup",
  "me.backupDesc": "Export an encrypted archive (.ocnbk) with the content chosen below.",
  "me.scopeTitle": "What to include",
  "me.scope.full": "Full backup",
  "me.scope.fullDesc": "Contacts and all messages",
  "me.scope.lite": "Lightweight backup",
  "me.scope.liteDesc": "Contacts and encrypted sessions only, no messages",
  "me.scope.liteNote": "After restoring a lightweight backup, earlier messages do not come back.",
  "me.scope.ageNote": "A backup restored long after it was made (about 90 days or more) may leave its older conversations unable to receive messages.",
  "me.backupWarn": "Note: Restoring a backup requires your 24-word recovery phrase. The phrase alone does not restore message history.",
  "me.exportBtn": "Export Encrypted Backup",
  "me.exporting": "Exporting...",
  "me.exportOk": "Exported to {path} ({bytes} bytes)",
  "me.exportTooMany": "99 backups already share this name. Please choose another file name.",
  "me.exportFailed": "The export did not finish. Please try again.",
  "me.exportBusy": "Another backup is already in progress. Please try again shortly.",
  "me.badPath": "Invalid path: please enter an absolute path (starting with /) or ~/...",
  // Recovery phrase panel (V1.1-A §5, §6, §7.3, §7.4)
  "me.mnemonicVal": "View any time after confirming it is you",
  "me.revealBtn": "View Recovery Phrase",
  "me.authReasonReveal": "Confirm it is you before showing the recovery phrase",
  "me.exportPhraseBtn": "Export Phrase File…",
  "me.showWords": "Show",
  "me.hideBtn": "Hide",
  "me.secondsLeft": "Put away in {seconds}s",
  "me.concealed.deadline": "The phrase was put away automatically.",
  "me.concealed.user": "Hidden.",
  "me.concealed.lock": "Locked. The phrase was put away.",
  "me.backupState.unconfirmed": "Backup not confirmed",
  "me.backupState.confirmed": "Backup confirmed",
  "me.backupState.hint": "Once you have a copy, enter two of the words to confirm.",
  "me.confirmBtn": "Confirm Backup",
  "me.spot.title": "Spot Check",
  "me.spot.desc": "Enter word {a} and word {b} (case does not matter).",
  "me.spot.label": "Word {n}",
  "me.spot.submit": "Submit",
  "me.spot.cancel": "Cancel",
  "me.spot.ok": "Backup confirmed.",
  "me.spot.authReason": "Confirm it is you before finishing the backup check",
  // App lock setting (§8.3)
  "me.lock.title": "App Lock",
  "me.lock.desc": "Lock automatically after a while without input; unlocking confirms it is you. Changing this asks again.",
  "me.lock.off": "Never",
  "me.lock.minutes": "{minutes} min",
  "me.lock.saved": "Saved.",
  "me.lock.authReason": "Confirm it is you before changing the app lock",
  "me.lock.authReasonUnlock": "Confirm it is you before unlocking OCN",
  // Typed guard errors (§9.3)
  "guard.error.auth_failed": "System authentication did not complete. Try again.",
  "guard.error.protection_unavailable": "Screenshot protection could not be turned on, so the phrase was not shown.",
  "guard.error.spot_check_failed": "The two words did not match. Check your copy and try again.",
  "guard.error.export_failed": "The phrase file was not written. Choose another location and try again.",
  "guard.error.settings": "The setting was not saved. Try again.",
  "guard.error.invalid_path": "Choose a full path for the file.",
  "guard.error.keychain_locked": "Your keychain is locked. Unlock it and try again.",
  "guard.error.keychain_unavailable": "The recovery phrase cannot be read right now. Try again in a moment.",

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
