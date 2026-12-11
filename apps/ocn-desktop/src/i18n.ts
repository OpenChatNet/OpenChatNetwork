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

/** Every line of the UI in both languages, as [zh-CN, en]. */
export const COPY: Record<string, readonly string[]> = {
  // App & Loading
  "app.starting": ["正在启动本地加密服务...", "Starting local encrypted service..."],
  "app.welcome": ["欢迎使用 OCN", "Welcome to OCN"],
  "app.welcomeDesc": [
    "您的加密密钥仅保存在本机钥匙串中，不上传任何服务器。",
    "Your encryption keys stay strictly in this device's keychain and are never uploaded.",
  ],
  "app.keychainUnavailable": ["身份凭证不可用", "Identity Credentials Unavailable"],
  "app.serviceInterrupted": ["后台服务已中断", "Background Service Stopped"],
  "app.keychainLostDesc": [
    "本机钥匙串中未找到身份凭证，但检测到历史数据。请解锁系统钥匙串后重试，或通过助记词 / 备份文件恢复。",
    "Identity credentials were not found in your keychain, though local data exists. Unlock your keychain and retry, or recover with your mnemonic or backup file.",
  ],
  "app.serviceFatalDesc": [
    "后台加密服务意外停止（{reason}）。您可以通过助记词或备份文件恢复会话。",
    "The background encryption service stopped unexpectedly ({reason}). You can recover your session with your mnemonic or backup file.",
  ],
  "app.retryUnlock": ["已解锁钥匙串，重试", "Keychain Unlocked, Retry"],
  // Onboarding / Recovery tabs
  "auth.tabCreate": ["创建新身份", "New Identity"],
  "auth.tabRestore": ["助记词恢复", "Recovery Phrase"],
  "auth.tabBackup": ["备份文件恢复", "Restore Backup"],
  "auth.createDesc": [
    "首次使用将为您生成独立的加密身份和 24 个助记词，请务必离线抄写保存。",
    "Create a fresh encrypted identity with a 24-word recovery phrase stored only on this device.",
  ],
  "auth.createBtn": ["创建新身份（生成 24 词助记词）", "Create Identity (24-Word Phrase)"],
  "auth.mnemonicOnceWarn": [
    "请离线抄写这 24 个词并妥善保存。之后可在「我的」中通过系统认证再次查看或导出，但手边没有副本时不要依赖它。",
    "Write these 24 words down offline and keep them safe. You can view or export them again on the Me page after confirming it is you, but do not rely on that alone.",
  ],
  "auth.restoreLabel": [
    "输入 24 词助记词（空格分隔；仅恢复身份密钥，不含历史聊天记录）",
    "Enter your 24-word recovery phrase (space-separated; restores identity keys only, not chat history)",
  ],
  "auth.restoreBtn": ["使用助记词恢复身份", "Restore Identity"],
  "auth.backupLabel": [
    "导入加密备份文件（需同时输入对应身份的 24 词助记词以解密）",
    "Import encrypted backup (.ocnbk) — requires the matching 24-word phrase to decrypt",
  ],
  "auth.backupMnemonicPlaceholder": ["对应身份的 24 词助记词", "Matching 24-word recovery phrase"],
  "auth.backupPathPlaceholder": ["备份文件完整路径 (.ocnbk)", "Full path to backup file (.ocnbk)"],
  "auth.error.identityMismatch": [
    "助记词与本地数据不匹配：请核对该设备最初使用的 24 词助记词，或改用之前导出的加密备份文件恢复。本地数据未被改动。",
    "The recovery phrase does not match the data on this device. Check the 24 words this device was first set up with, or restore from a previously exported encrypted backup. Your local data was not changed.",
  ],
  "auth.error.badMnemonic": [
    "助记词格式不正确：请核对是否为 24 个单词、以空格分隔。",
    "The recovery phrase is not valid: check that it has 24 words separated by spaces.",
  ],
  "auth.error.backupImportFailed": [
    "无法从这个备份文件恢复：请确认文件路径正确，且输入的是导出该备份时所用身份的 24 词助记词。",
    "This backup could not be restored: check that the file path is correct and that the phrase is the 24 words of the identity that exported it.",
  ],
  "auth.backupFileKind": ["OCN 备份文件", "OCN backup"],
  "auth.error.generic": ["操作未完成，请重试。", "The operation did not complete. Please try again."],
  "auth.chooseFile": ["选择文件", "Choose File"],
  "auth.importPhraseFile": ["从文件导入助记词", "Import phrase from file"],
  "auth.importPhraseNo24": ["文件里没有找到 24 个词的助记词。", "No 24-word recovery phrase was found in that file."],
  "auth.importBtn": ["导入备份并恢复", "Import Backup & Restore"],
  "auth.importOldHint": [
    "恢复较早的备份后，备份之后的消息可能已无法取回。",
    "After restoring an older backup, messages sent after that backup may be impossible to retrieve.",
  ],
  // Creation page (V1.1-A §7.1, §7.2)
  "auth.writtenBtn": ["我已抄写，进入 OCN", "I Wrote It Down, Enter OCN"],
  "auth.laterBtn": ["稍后备份", "Back Up Later"],
  "auth.exportPhraseBtn": ["导出助记词文件…", "Export Phrase File…"],
  "auth.exportPhraseOk": [
    "助记词已导出到：{path}。请尽快挪到安全的地方，避免留在云盘同步目录。",
    "Phrase exported to: {path}. Move it somewhere safe soon, and out of any cloud-synced folder.",
  ],
  "auth.cloudHint": [
    "避免保存到会自动同步到云盘的目录；建议存离线 U 盘或打印后删除文件；不要和 .ocnbk 加密备份放在同一个目录。",
    "Avoid folders that sync to a cloud drive. An offline USB stick is safer, or print it and delete the file. Do not keep it in the same folder as your .ocnbk backup.",
  ],
  "auth.protectionOn": [
    "已开启防截屏：截图和录屏拍不到这 24 个词。",
    "Screenshot protection is on: screenshots and recordings cannot capture these 24 words.",
  ],
  "auth.protectionOff": [
    "未能开启防截屏：截图和录屏可能拍到这 24 个词，请在无人处抄写。",
    "Screenshot protection could not be turned on: screenshots and recordings may capture these 24 words. Write them down in private.",
  ],
  "auth.protectionUnsupported": [
    "此平台不支持防截屏：截图和录屏可能拍到这 24 个词，请在无人处抄写。",
    "This platform has no screenshot protection: screenshots and recordings may capture these 24 words. Write them down in private.",
  ],
  "auth.creationConcealed": [
    "助记词已收起，可在「我的」中通过系统认证再次查看或导出。",
    "The phrase was put away. You can view or export it again on the Me page after confirming it is you.",
  ],
  "auth.authReasonExport": ["导出助记词前需确认是您本人", "Confirm it is you before exporting the recovery phrase"],
  // Authentication unavailable, by reason (§3.4)
  "auth.unavailable.no_passcode": [
    "这台电脑没有设置登录密码或 Windows Hello PIN，无法进行系统认证。请在系统设置中设置后重试。",
    "This computer has no login password or Windows Hello PIN, so system authentication cannot run. Set one up in system settings and retry.",
  ],
  "auth.unavailable.locked_out": [
    "系统认证因多次失败被暂时停用，请稍后再试。",
    "System authentication is paused after too many failed attempts. Try again in a moment.",
  ],
  "auth.unavailable.unknown": [
    "现在无法进行系统认证，请稍后重试。",
    "System authentication is not available right now. Try again in a moment.",
  ],
  // Lock screen (§4.5)
  "lock.title": ["OCN 已锁定", "OCN Is Locked"],
  "lock.desc": ["离开一段时间后应用会自动锁定。", "OCN locks itself after a while without input."],
  "lock.unlockBtn": ["解锁", "Unlock"],
  "lock.retryBtn": ["重试解锁", "Retry Unlock"],
  // NavBar
  "nav.chats": ["会话", "Chats"],
  "nav.contacts": ["联系人", "Contacts"],
  "nav.relays": ["中继网络", "Relay Network"],
  "nav.me": ["我的", "Me"],
  "nav.settings": ["设置", "Settings"],
  "nav.lockNow": ["立即锁定", "Lock Now"],
  "nav.backupDot": ["尚未确认已备份助记词", "Recovery phrase backup not confirmed"],
  // StatusDot
  "status.unknown": ["后台服务状态未知", "Service status unknown"],
  "status.connected": ["已连接", "Connected"],
  "status.offline": ["未连中继", "No Relays"],
  "status.searching": ["查找中继…", "Searching…"],
  "status.unstable": ["链路不稳", "Unstable"],
  "status.down": ["连接异常", "Disconnected"],
  "status.tooltip": [
    "{label}；已连接中继 {count} 个{err}（点击查看中继状态）",
    "{label}; {count} relay(s) connected{err} (click to inspect)",
  ],
  "status.lastError": ["；最近错误: {err}", "; last error: {err}"],
  "status.aria": ["查看中继网络状态", "View relay network status"],
  "status.times": ["{n} 次", "{n}x"],
  "status.lanFallback": ["；未连上公网中继，已开启局域网中继发现", "; no public relay linked, LAN relay discovery is on"],
  "status.lanFallbackShort": ["已开局域网发现", "LAN discovery on"],
  // Chats & Sidebar
  "chats.addContact": ["添加联系人", "Add Contact"],
  "chats.searchPlaceholder": ["搜索联系人昵称或会话...", "Search contacts or chats..."],
  "chats.pendingSection": ["等待对方接受", "Pending Acceptance"],
  "chats.activeSection": ["已建立会话", "Active Chats"],
  "chats.pendingBadge": ["等待接受", "Pending"],
  "chats.pendingPreview": ["邀请已发送 · 等待对方确认", "Invite sent · Waiting for peer to confirm"],
  "chats.encryptedPreview": ["端到端加密单聊", "End-to-end encrypted chat"],
  "chats.emptyHint": ["选择一个会话，或添加新联系人开始私密聊天", "Select a chat, or add a new contact to start messaging privately"],
  "chats.e2eeBadge": ["端到端加密", "E2E Encrypted"],
  "chats.sessionId": ["会话 ID", "Session ID"],
  "chats.detailsTooltip": ["联系人详情与安全指纹", "Contact Details & Fingerprint"],
  "chats.pendingBannerTitle": ["等待对方接受邀请", "Waiting for Peer to Accept"],
  "chats.pendingBannerDesc": [
    "已发送加密连接邀请，对方确认后即建立会话；约 3 天内未确认将不再重发。",
    "Your encrypted invite has been sent. The chat opens once the peer confirms; resending stops after about 3 days.",
  ],
  "chats.resendBtn": ["重新发送邀请", "Resend Invite"],
  "chats.resending": ["重发中...", "Resending..."],
  "chats.resentOk": ["已重新发送邀请，请等待对方确认", "Invite resent. Waiting for peer to confirm."],
  "chats.resentNone": ["当前没有可重发的有效邀请", "No active pending invites to resend."],
  "chats.resend.failed": ["重新发送失败，请重试。", "Could not resend the invite. Please try again."],
  "chats.expiredBadge": ["已过期", "Expired"],
  "chats.resendExpiredHint": [
    "邀请已过期，已停止重发；对方此时才接受，可能收不到邀请。可以移除后重新添加联系人。",
    "This invite has expired and is no longer being resent, so the peer may not receive it. Remove it and add the contact again.",
  ],
  "chats.ticketExpired": [
    "此会话的加密连接已过期（长时间未联系）。请重新交换名片建立会话。",
    "This conversation's secure connection has expired (no contact for a long time). Exchange cards again to start a new chat.",
  ],
  "chats.ticketExpiredAction": ["去联系人页重新添加", "Go to Contacts to Add Again"],
  "chats.removeBtn": ["移除", "Remove"],
  "chats.removeConfirmText": [
    "移除后这个邀请不再显示，也不会再重发。确定移除吗？",
    "This invite will no longer be listed or resent. Remove it?",
  ],
  "chats.removeConfirmBtn": ["移除", "Remove"],
  "chats.removeCancel": ["取消", "Cancel"],
  "chats.remove.notPending": ["这个邀请已不在待加入列表里，列表已刷新。", "This invite is no longer pending. The list has been refreshed."],
  "chats.remove.failed": ["移除失败，请重试。", "Could not remove the invite. Please try again."],
  "chats.retry": ["重试", "Retry"],
  "chats.retry.failed": ["没能再发出去，请稍后重试。", "Could not send it again. Please try again later."],
  "chats.retry.noRelays": [
    "还没有连上中继，消息发不出去；请稍后再试。",
    "No relay is connected yet, so the message cannot go out. Try again in a moment.",
  ],
  "chats.e2eeBanner": [
    "消息全程端到端加密 · 仅双方设备可解密阅读",
    "End-to-end encrypted · Only you and your contact can read these messages",
  ],
  "chats.inviteAccepted.inbound": ["对方已接受邀请", "Peer accepted your invite"],
  "chats.inviteAccepted.outbound": ["你已接受邀请", "You accepted the invite"],
  "chats.inputPlaceholder": [
    "输入消息…（Enter 发送，Shift+Enter 换行）",
    "Type a message... (Enter to send, Shift+Enter for new line)",
  ],
  "chats.send": ["发送", "Send"],
  "chats.emojiTooltip": ["插入表情", "Insert Emoji"],
  "chats.timeToday": ["{time}", "{time}"],
  "chats.timeYesterday": ["昨天 {time}", "Yesterday {time}"],
  "chats.yesterday": ["昨天", "Yesterday"],
  "chats.timeEarlier": ["{month}月{day}日 {time}", "{monthEn} {day}, {time}"],
  "chats.copyMsg": ["复制", "Copy"],
  "chats.copiedMsg": ["已复制", "Copied"],
  "chats.acksTooltip": ["对方设备已确认送达", "Delivered to peer device"],
  "chats.groupPreview": ["{name}：{body}", "{name}: {body}"],
  "contextMenu.createGroup": ["发起群聊", "New group"],
  // Contact Info Drawer
  "drawer.title": ["联系人详情", "Contact Details"],
  "drawer.remarkLabel": ["联系人备注名", "Contact Nickname"],
  "drawer.remarkPlaceholder": ["输入便于识别的备注名...", "Set a friendly nickname..."],
  "drawer.save": ["保存", "Save"],
  "drawer.saved": ["已保存", "Saved"],
  "drawer.statusOnline": ["● 端到端加密 · 多中继可达", "● E2E Encrypted · Multi-Relay Reachable"],
  "drawer.statusPending": ["● 等待对方接受邀请", "● Waiting for Invite Acceptance"],
  "drawer.fingerprintLabel": ["会话安全指纹", "Session Security Fingerprint"],
  "drawer.fingerprintHint": [
    "与对方在别的渠道核对这串指纹：两边一致说明只有你们两台设备在这个会话里；不一致说明会话里多了人，或对方的设备密钥变了。",
    "Compare this fingerprint with your contact over another channel: if both sides match, only your two devices are in this conversation; if they differ, someone else joined, or your contact's device key changed.",
  ],
  "drawer.fingerprintPending": ["对方接受后生成", "Generated once your contact accepts"],
  "drawer.fingerprintUnavailable": ["暂时读不到指纹，请稍后再试。", "The fingerprint cannot be read right now. Try again later."],
  "drawer.fingerprintExpand": ["展开", "Expand"],
  "drawer.fingerprintCollapse": ["收起", "Collapse"],
  "drawer.remarkFailed": ["备注没有保存，请重试。", "The nickname was not saved. Try again."],
  "drawer.copy": ["复制", "Copy"],
  "drawer.copied": ["已复制", "Copied"],
  // GapBar
  "gap.notice": [
    "部分消息可能缺失：有中继已不再保留这个会话的一段时间的消息（离线较久，或恢复了较早的备份）。经其他中继收到的消息不受影响。",
    "Some messages may be missing: a relay no longer keeps part of this conversation's history (a long time offline, or an older backup was restored). Messages received through another relay are not affected.",
  ],
  "gap.resolving": ["同步中...", "Syncing..."],
  "gap.resolve": ["重新同步", "Sync again"],
  // Delivery states
  "state.0": ["发送中", "Sending"],
  "state.1": ["已发出", "Sent"],
  "state.2": ["多节点已存", "Replicated"],
  "state.3": ["发送失败", "Failed"],
  "state.4": ["已送达", "Delivered"],
  "state.0.tip": ["正在加密并发送至中继节点", "Encrypting and sending to relays"],
  "state.1.tip": ["已由主中继节点接收缓存", "Cached by primary relay"],
  "state.2.tip": ["已冗余存储于多个中继节点，离线不丢消息", "Stored redundantly across multiple relays"],
  "state.3.tip": ["中继节点没有接收这条消息，点击「重试」再发一次", "No relay took this message; press Retry to send it again"],
  "state.4.tip": ["对方设备已解密并确认收到", "Decrypted and confirmed by peer device"],
  // Contacts page
  "contacts.newFriends": ["新的朋友", "New Friends"],
  "contacts.subtitle": [
    "导入对方的名片建立端到端加密单聊；邀请发出后约 3 天内有效。",
    "Import a contact's card to start an end-to-end encrypted chat. Invites remain valid for about 3 days.",
  ],
  "contacts.contactEmpty": ["还没有联系人。点「新的朋友」导入对方的名片。", "No contacts yet. Open New Friends to import a card."],
  "contacts.sendMessage": ["发消息", "Send a Message"],
  "contacts.localOnlyHint": [
    "备注名和你设置的图片只保存在这台设备；对方改昵称或头像不会覆盖它们。",
    "Your remark and the picture you chose stay on this device; your contact changing their nickname or picture does not override them.",
  ],
  "contacts.picture.change": ["点击头像设置本地图", "Click the picture to choose your own image"],
  "contacts.picture.mark": ["本地图", "Your own picture"],
  "contacts.picture.inUse": [
    "正在使用你设置的图片，对方同步的头像已隐藏。",
    "The picture you chose is in use; your contact's synced picture is hidden.",
  ],
  "contacts.picture.clear": ["清除本地图", "Clear my picture"],
  "contacts.picture.gone": ["这个联系人已不在，图片没有保存。", "This contact is gone; the picture was not saved."],
  "contacts.generating": ["正在生成身份名片...", "Generating identity card..."],
  "contacts.copyCard": ["复制名片内容", "Copy Card Text"],
  "contacts.copiedCard": ["已复制到剪贴板", "Copied to Clipboard"],
  "contacts.addTitle": ["添加联系人", "Add Contact"],
  "contacts.addPlaceholder": ["粘贴对方分享的身份名片文本...", "Paste your friend's identity card hex text..."],
  "contacts.addBtn": ["导入名片并添加联系人", "Import Card & Add Contact"],
  "contacts.importFile": ["从文件导入", "Import from File"],
  "contacts.addSuccess": [
    "已发送加密邀请，对方在约 3 天内确认后即建立会话（{id}）",
    "Encrypted invite sent. The chat opens once your contact confirms within about 3 days ({id}).",
  ],
  "contacts.pendingTitle": ["待对方接受的邀请", "Pending Invites"],
  "contacts.receivedTitle": ["收到的邀请", "Invitations"],
  "contacts.requestLine": ["请求添加你为朋友", "wants to add you as a friend"],
  "friends.request.title": ["申请添加你为联系人", "wants to add you as a contact"],
  "friends.request.cardExpired": ["对方的名片已过期，请让对方重新发送申请。", "Their card ran out. Ask them to send the request again."],
  "friends.greetingPlaceholder": ["附言（可选，对方会在申请里看到）", "A few words with your request (optional, they will see it)"],
  "friends.outgoing.title": ["我发出的申请", "Requests you sent"],
  "friends.outgoing.withdraw": ["撤回", "Withdraw"],
  "friends.outgoing.withdrawFailed": ["撤回失败，请重试。", "Could not withdraw — try again."],
  "contacts.sentLine": ["已发送申请", "Request sent"],
  "contacts.accept": ["接受", "Accept"],
  "contacts.decline": ["拒绝", "Decline"],
  "contacts.declined": ["已拒绝", "Declined"],
  "contacts.acceptFailed": ["接受失败，请让对方重新发送邀请", "Could not accept — ask the sender to invite you again"],
  "contacts.manualResend": ["手动重发邀请", "Resend Invites"],
  "contacts.pendingItemHint": ["等待对方确认（过期后需重新导入名片）", "Waiting for peer to confirm (re-import card if expired)"],
  "contacts.ttlExpired": ["已过期", "Expired"],
  "contacts.ttlMinutes": ["约 {min} 分钟", "about {min} minutes"],
  "contacts.ttlHours": ["约 {n} 小时", "about {n} hours"],
  "contacts.ttlDays": ["约 {n} 天", "about {n} days"],
  "contacts.resendAttempted": ["已尝试重发邀请 {n} 次", "Resend attempted {n} time(s)"],
  "contacts.error.badCard": [
    "名片内容无法识别：请核对粘贴的是对方完整的身份名片。",
    "That card could not be read: check that you pasted your contact's full identity card.",
  ],
  "contacts.error.noRelays": [
    "还没有连上中继，邀请发不出去；请稍后再试。",
    "No relay is connected yet, so the invite cannot go out. Try again in a moment.",
  ],
  "contacts.error.rejected": ["中继没有接受这次邀请，请稍后重试。", "The relays declined this invite. Try again in a moment."],
  "contacts.error.failed": ["联系人没有添加成功，请重试。", "The contact was not added. Please try again."],
  "contacts.error.cannotAddSelf": ["不能添加自己为联系人。", "You can't add yourself as a contact."],
  "contacts.error.alreadyContact": ["该联系人已在列表中，无需重复添加。", "This contact is already in your list."],
  "contacts.error.inviteAlreadyPending": [
    "已向该联系人发送过邀请，等待对方接受。",
    "An invite is already waiting for this contact to accept.",
  ],
  "contacts.error.cardUsed": [
    "这张名片已经用过，请让对方重新生成名片。",
    "This card has already been used. Ask them to generate a new card.",
  ],
  "contacts.error.cardExpired": ["这张名片已过期，请让对方重新生成名片。", "This card has expired. Ask them to generate a new one."],
  "contacts.error.greetingTooLong": ["附言太长了，请删到 80 个字以内。", "The greeting is too long — keep it under 80 characters."],
  "contacts.notice.requested": [
    "已向 {name} 发送好友申请，等待对方接受。",
    "Friend request sent to {name}. Waiting for them to accept.",
  ],
  "contacts.notice.requestPending": [
    "已经向对方发送过申请，等待对方接受。",
    "You already sent them a request. Waiting for them to accept.",
  ],
  "contacts.error.generic": ["操作失败，请重试。", "That didn't work. Please try again."],
  "contacts.delete.menu": ["更多操作", "More actions"],
  "contacts.delete.action": ["删除", "Delete"],
  "contacts.delete.confirmTitle": ["确认删除{name}吗？", "Delete {name}?"],
  "contacts.delete.confirmBody": [
    "删除后将无法再与对方会话，聊天记录一并删除。如需重新联系，请重新交换名片。",
    "After deleting you can no longer chat with this contact, and the chat history goes with them. To reconnect, exchange cards again.",
  ],
  "contacts.delete.confirm": ["删除", "Delete"],
  "contacts.delete.gone": [
    "这个联系人已不在列表中，列表已刷新。",
    "This contact is no longer in your list. The list has been refreshed.",
  ],
  "contacts.delete.failed": ["删除失败，请重试。", "Could not delete the contact. Please try again."],
  // Relays page
  "relays.title": ["中继网络", "Relay Network"],
  "relays.subtitle": [
    "消息经由多个盲化中继节点加密转发，中继节点无法查看任何聊天内容。",
    "Messages travel through multiple blind relays with end-to-end encryption. Relays can never read your messages.",
  ],
  "relays.keepOneError": [
    "至少需要保留 1 个可用中继节点，否则将无法收发消息",
    "At least 1 active relay must remain enabled to send and receive messages.",
  ],
  "relays.colRole": ["角色", "Role"],
  "relays.colNode": ["节点指纹", "Relay Fingerprint"],
  "relays.colRtt": ["延迟", "Latency"],
  "relays.colStatus": ["状态", "Status"],
  "relays.colAction": ["操作", "Action"],
  "relays.rolePrimary": ["主中继", "Primary"],
  "relays.roleBackup": ["备用中继", "Backup"],
  "relays.unnamed": ["未命名节点", "Unnamed Relay"],
  "relays.connected": ["● 已连接", "● Online"],
  "relays.disconnected": ["未连接", "Offline"],
  "relays.blocked": ["已屏蔽", "Blocked"],
  "relays.unblock": ["解除屏蔽", "Unblock"],
  "relays.block": ["屏蔽节点", "Block"],
  "relays.keepOneTip": ["至少保留 1 个可用中继", "Keep at least 1 active relay"],
  "relays.connect": ["连接网络", "Connect"],
  "relays.search": ["重新查找", "Search again"],
  "relays.searching": ["正在查找中继…", "Searching for relays…"],
  "relays.noneFound": ["没有找到中继，30 秒后自动重试", "No relay found; trying again in 30 s"],
  "relays.bootstrap.title": ["引导节点", "Bootstrap relays"],
  "relays.bootstrap.hint": [
    "每行一个中继地址，# 开头的行是注释。这里填额外的中继，保存后在下次启动时生效；内置的种子中继始终会连接，不用写。要完全只用这里的地址，把第一行写成小写的 replace。",
    "One relay address per line; lines starting with # are comments. These are extra relays, in effect at the next start; the built-in seed relay is always dialled, no need to list it. To use only these addresses, make the first line a lowercase `replace`.",
  ],
  "relays.bootstrap.envNote": [
    "已设置环境变量 OCN_BOOTSTRAP，启动时以它为准，这里只读。",
    "The OCN_BOOTSTRAP environment variable is set and decides the list at start; this is read-only.",
  ],
  "relays.bootstrap.replaceNote": [
    "第一行的 replace 表示只用下面这些地址，不再连接内置种子中继（企业内网）。",
    "A first line of `replace` means only the addresses below are used; the built-in seed relay is not dialled (intranet deployment).",
  ],
  "relays.bootstrap.save": ["保存", "Save"],
  "relays.bootstrap.reset": ["恢复默认", "Restore default"],
  "relays.bootstrap.saved": ["已保存，下次启动生效。", "Saved. Takes effect at the next start."],
  "relays.bootstrap.invalidLines": [
    "第 {lines} 行不是有效的中继地址，未保存。",
    "Line {lines} is not a valid relay address; nothing was saved.",
  ],
  "relays.bootstrap.noAddress": [
    "至少需要一个中继地址；想回到内置种子中继请点「恢复默认」。",
    "The list needs at least one relay address; use Restore default to go back to the built-in seed relay.",
  ],
  "relays.bootstrap.saveFailed": ["保存失败，请重试。", "Could not save. Please try again."],
  "relays.bootstrap.resetDone": ["已恢复为内置种子中继。", "Back to the built-in seed relay."],
  "relays.bootstrap.loadFailed": ["读取引导列表失败。", "Could not read the bootstrap list."],
  "relays.summary": ["找到 {total} 个中继，{linked} 个已连接", "{linked} of {total} relays connected"],
  "relays.remove": ["移除", "Remove"],
  "relays.removeTip": ["从列表移除；重新上线后可再次查找到", "Take it off the list; it can be found again once it is back online"],
  "relays.removeFailed": ["移除失败，请稍后重试", "Could not remove; try again later"],
  "relays.searchFailed": ["这次查找没有完成，请稍后重试", "This search did not finish. Try again later"],
  "relays.blockFailed": ["屏蔽设置没有保存，请重试。", "The block setting was not saved. Try again."],
  "relays.loadFailed": ["中继列表没有读到，请稍后重试。", "Could not read the relays. Try again later."],
  "relays.lan.title": ["局域网中继发现", "LAN relay discovery"],
  "relays.lan.about": [
    "在同一局域网内查找中继（mDNS）。默认关闭；启动 10 秒内连不上任何公网中继时自动开启，下次启动仍先试公网。手动关闭后，本应用在重启前仍可能应答局域网的发现请求。",
    "Looks for relays on the same local network (mDNS). Off by default; turned on by itself when no public relay links within 10 s of starting. The next start tries the public network first again. After you turn it off, this app may still answer LAN discovery requests until it is restarted.",
  ],
  "relays.lan.switch": ["局域网中继发现开关", "LAN relay discovery switch"],
  "relays.lan.autoNotice": [
    "未连上公网中继，已自动开启局域网发现；下次启动仍会先试公网。",
    "No public relay linked, so LAN discovery was turned on by itself; the next start tries the public network first.",
  ],
  "relays.lan.startFailed": [
    "局域网发现无法开启，公网中继不受影响；详情见日志。",
    "LAN discovery could not be turned on; public relays are not affected. See the log for details.",
  ],
  "relays.lan.saveFailed": [
    "设置未能保存，开关保持原样，请重试。",
    "The setting could not be saved; the switch is unchanged. Try again.",
  ],
  "relays.lan.failed": ["局域网发现开关操作失败，请重试。", "The LAN discovery switch failed; try again."],
  "relays.lanTag": ["局域网", "LAN"],
  // Me page
  "me.title": ["我的", "Me"],
  "me.defaultNickname": ["我", "Me"],
  "me.loading": ["正在读取身份信息...", "Loading identity..."],
  "me.userIdLabel": ["我的用户 ID（UserID）", "My User ID (UserID)"],
  "me.nicknameLabel": ["昵称", "Nickname"],
  "me.nickname.saved": ["已保存", "Saved"],
  "me.profile.saveFailed": ["资料没有保存，请重试。", "Your profile was not saved. Try again."],
  "me.showCard": ["出示我的名片", "Present My Card"],
  "me.userIdCopied": ["已复制", "Copied"],
  "me.userIdExpand": ["展开", "Expand"],
  "me.userIdCollapse": ["收起", "Collapse"],
  "me.avatar.change": ["点击更换头像", "Click to change your picture"],
  "me.avatar.reset": ["恢复默认头像", "Reset Picture"],
  "me.avatar.tooLarge": [
    "这张图片压缩后仍超过 15 KB，请换一张更简单的图片。",
    "This picture is still over 15 KB after compression; try a simpler one.",
  ],
  "me.avatar.unreadable": ["这个文件不是可识别的图片。", "This file is not a readable image."],
  "me.avatar.invalid": ["这张图片不能用：请换一张 JPG 或 WebP 图片。", "This picture cannot be used: try a JPG or WebP image."],
  "me.avatar.crop.title": ["调整头像", "Adjust Picture"],
  "me.avatar.crop.zoom": ["缩放", "Zoom"],
  "me.avatar.crop.cancel": ["取消", "Cancel"],
  "me.avatar.crop.use": ["使用", "Use"],
  "me.pickLocation": ["选择保存位置", "Choose Location"],
  "me.mnemonic": ["助记词备份", "Recovery Phrase"],
  "me.backupTitle": ["加密备份", "Encrypted Backup"],
  "me.backupDesc": [
    "导出加密归档文件（.ocnbk），内容按下面的选择。",
    "Export an encrypted archive (.ocnbk) with the content chosen below.",
  ],
  "me.scopeTitle": ["备份内容", "What to include"],
  "me.scope.full": ["完整备份", "Full backup"],
  "me.scope.fullDesc": ["联系人和全部聊天记录", "Contacts and all messages"],
  "me.scope.lite": ["轻量备份", "Lightweight backup"],
  "me.scope.liteDesc": ["只有联系人和加密会话，不含聊天记录", "Contacts and encrypted sessions only, no messages"],
  "me.scope.liteNote": [
    "轻量备份恢复后，之前的聊天记录不会回来。",
    "After restoring a lightweight backup, earlier messages do not come back.",
  ],
  "me.scope.ageNote": [
    "备份放得太久（约 90 天以上）再恢复，里面的旧会话可能收不到消息。",
    "A backup restored long after it was made (about 90 days or more) may leave its older conversations unable to receive messages.",
  ],
  "me.backupWarn": [
    "注意：恢复备份时必须同时输入 24 词助记词解密；仅凭助记词无法找回历史聊天记录。",
    "Note: Restoring a backup requires your 24-word recovery phrase. The phrase alone does not restore message history.",
  ],
  "me.exportBtn": ["导出加密备份", "Export Encrypted Backup"],
  "me.exporting": ["导出中...", "Exporting..."],
  "me.exportOk": ["已导出到：{path}（{bytes} 字节）", "Exported to {path} ({bytes} bytes)"],
  "me.exportTooMany": ["同名备份已有 99 份，请换一个文件名。", "99 backups already share this name. Please choose another file name."],
  "me.exportFailed": ["导出未完成，请重试。", "The export did not finish. Please try again."],
  "me.exportBusy": ["已有备份任务正在进行，请稍后重试", "Another backup is already in progress. Please try again shortly."],
  "me.badPath": [
    "路径无法解析：请输入绝对路径（以 / 开头）或 ~/ 开头的路径",
    "Invalid path: please enter an absolute path (starting with /) or ~/...",
  ],
  "me.badExtension": ["文件名需要以 .ocnbk 结尾。", "The file name must end with .ocnbk."],
  // Recovery phrase panel (V1.1-A §5, §6, §7.3, §7.4)
  "me.mnemonicVal": ["可随时查看，查看前需通过系统认证", "View any time after confirming it is you"],
  "me.revealBtn": ["查看助记词", "View Recovery Phrase"],
  "me.authReasonReveal": ["查看助记词前需确认是您本人", "Confirm it is you before showing the recovery phrase"],
  "me.exportPhraseBtn": ["导出助记词文件…", "Export Phrase File…"],
  "me.showWords": ["显示", "Show"],
  "me.hideBtn": ["收起", "Hide"],
  "me.secondsLeft": ["{seconds} 秒后自动收起", "Put away in {seconds}s"],
  "me.concealed.deadline": ["助记词已自动收起。", "The phrase was put away automatically."],
  "me.concealed.user": ["已收起。", "Hidden."],
  "me.concealed.lock": ["已锁定，助记词已收起。", "Locked. The phrase was put away."],
  "me.backupState.unconfirmed": ["尚未确认已备份", "Backup not confirmed"],
  "me.backupState.confirmed": ["已确认备份", "Backup confirmed"],
  "me.backupState.hint": ["抄写完后，输入其中两个词确认一下。", "Once you have a copy, enter two of the words to confirm."],
  "me.confirmBtn": ["确认已抄写", "Confirm Backup"],
  "me.spot.title": ["抽查两个词", "Spot Check"],
  "me.spot.desc": ["请输入第 {a} 个和第 {b} 个词（不分大小写）。", "Enter word {a} and word {b} (case does not matter)."],
  "me.spot.label": ["第 {n} 个词", "Word {n}"],
  "me.spot.submit": ["提交", "Submit"],
  "me.spot.cancel": ["取消", "Cancel"],
  "me.spot.ok": ["已确认备份。", "Backup confirmed."],
  "me.spot.authReason": ["继续确认备份前需确认是您本人", "Confirm it is you before finishing the backup check"],
  // App lock setting (§8.3)
  "me.lock.title": ["应用锁", "App Lock"],
  "me.lock.desc": [
    "离开一段时间后自动锁定，解锁需通过系统认证。更改此设置需再次认证。",
    "Lock automatically after a while without input; unlocking confirms it is you. Changing this asks again.",
  ],
  "me.lock.off": ["不锁定", "Never"],
  "me.lock.minutes": ["{minutes} 分钟", "{minutes} min"],
  "me.lock.saved": ["已保存。", "Saved."],
  "me.lock.authReason": ["更改应用锁设置前需确认是您本人", "Confirm it is you before changing the app lock"],
  "me.lock.authReasonUnlock": ["解锁 OCN 前需确认是您本人", "Confirm it is you before unlocking OCN"],
  // Typed guard errors (§9.3)
  "guard.error.auth_failed": ["系统认证没有完成，请重试。", "System authentication did not complete. Try again."],
  "guard.error.protection_unavailable": [
    "无法开启防截屏，未显示助记词。",
    "Screenshot protection could not be turned on, so the phrase was not shown.",
  ],
  "guard.error.spot_check_failed": [
    "两个词不正确，请对照您的副本再试一次。",
    "The two words did not match. Check your copy and try again.",
  ],
  "guard.error.export_failed": [
    "助记词文件没有写入，请换一个位置再试。",
    "The phrase file was not written. Choose another location and try again.",
  ],
  "guard.error.settings": ["设置没有保存下来，请重试。", "The setting was not saved. Try again."],
  "guard.error.invalid_path": ["请选择一个完整的保存路径。", "Choose a full path for the file."],
  "guard.error.keychain_locked": ["系统钥匙串已锁定，请先解锁后重试。", "Your keychain is locked. Unlock it and try again."],
  "guard.error.keychain_unavailable": [
    "暂时读不到助记词，请稍后重试。",
    "The recovery phrase cannot be read right now. Try again in a moment.",
  ],
  // Chat history management (spec 2026-11-28)
  "contextMenu.copy": ["复制", "Copy"],
  "contextMenu.clearHistory": ["清理聊天记录", "Clear Chat History"],
  "contextMenu.deleteConversation": ["删除会话", "Delete Conversation"],
  "contextMenu.deleteInviteRequest": ["删除", "Delete"],
  "history.clear.title": ["清理聊天记录", "Clear Chat History"],
  "history.clear.body": [
    "将删除「{name}」的 {count} 条聊天记录（{size}）。联系人和加密状态保留，对方不受影响。",
    "The {count} messages ({size}) of “{name}” will be deleted. The contact and the encryption are kept; the other side is not affected.",
  ],
  "history.clear.empty": ["「{name}」没有聊天记录。", "“{name}” has no chat history."],
  "history.clear.confirm": ["清理", "Clear"],
  "history.clearBatch.body": [
    "将删除 {conversations} 个会话的 {count} 条聊天记录（{size}）。联系人和加密状态保留，对方不受影响。",
    "The {count} messages ({size}) of {conversations} conversations will be deleted. Contacts and encryption are kept; the other side is not affected.",
  ],
  "history.delete.title": ["删除会话", "Delete Conversation"],
  "history.delete.body": [
    "「{name}」将从聊天列表移除，{count} 条记录（{size}）将被删除。联系人仍在通讯录，对方发来新消息时会话会重新出现。",
    "“{name}” will be removed from the chats list, and its {count} messages ({size}) deleted. The contact stays in Contacts; the conversation comes back when a new message arrives.",
  ],
  "history.delete.bodyEmpty": [
    "「{name}」将从聊天列表移除。联系人仍在通讯录，对方发来新消息时会话会重新出现。",
    "“{name}” will be removed from the chats list. The contact stays in Contacts; the conversation comes back when a new message arrives.",
  ],
  "history.delete.bodyGroup": [
    "「{name}」将从聊天列表移除，{count} 条记录（{size}）将被删除。这只是本地操作，不会退出群聊；群里有新消息时会话会重新出现。",
    "\"{name}\" leaves the chats list and {count} messages ({size}) are deleted. This is local only — you stay in the group, and the conversation comes back with the next message.",
  ],
  "history.delete.bodyGroupEmpty": [
    "「{name}」将从聊天列表移除。这只是本地操作，不会退出群聊；群里有新消息时会话会重新出现。",
    "\"{name}\" leaves the chats list. This is local only — you stay in the group, and the conversation comes back with the next message.",
  ],
  "history.delete.confirm": ["删除", "Delete"],
  "history.deleteBatch.body": [
    "{conversations} 个会话将从聊天列表移除，{count} 条记录（{size}）将被删除。联系人仍在通讯录，对方发来新消息时会话会重新出现。",
    "{conversations} conversations will be removed from the chats list, and their {count} messages ({size}) deleted. Contacts stay in Contacts; a conversation comes back when a new message arrives.",
  ],
  "history.deleteBatch.bodyEmpty": [
    "{conversations} 个会话将从聊天列表移除。联系人仍在通讯录，对方发来新消息时会话会重新出现。",
    "{conversations} conversations will be removed from the chats list. Contacts stay in Contacts; a conversation comes back when a new message arrives.",
  ],
  "history.manage.title": ["聊天记录管理", "Chat History"],
  "history.manage.summary": ["聊天记录占用 {size}", "Chat history takes {size}"],
  "history.manage.summaryDb": ["聊天记录占用 {size} · 数据库 {db}", "Chat history takes {size} · Database {db}"],
  "history.manage.count": ["{count} 条", "{count} messages"],
  "history.manage.selectAll": ["全选", "Select All"],
  "history.manage.selectNone": ["全不选", "Select None"],
  "history.manage.clearSelected": ["清理所选记录", "Clear Selected"],
  "history.manage.deleteSelected": ["删除所选会话", "Delete Selected"],
  "history.manage.selected": ["已选 {conversations} 个 · 共 {size}", "{conversations} selected · {size}"],
  "history.manage.clearing": ["正在清理…", "Clearing…"],
  "history.manage.deleting": ["正在删除…", "Deleting…"],
  "history.manage.cleared": [
    "已清理 {conversations} 个会话，共 {size}。",
    "Cleared {conversations} conversations, {size} in total.",
  ],
  "history.manage.deleted": [
    "已删除 {conversations} 个会话，共 {size}。",
    "Deleted {conversations} conversations, {size} in total.",
  ],
  "history.manage.empty": ["还没有聊天记录", "No chat history yet"],
  "history.failed": ["操作没有完成，请重试。", "That did not finish. Please try again."],
  // Settings page
  "settings.title": ["设置", "Settings"],
  "settings.section.appearance": ["外观", "Appearance"],
  "settings.section.language": ["语言", "Language"],
  "settings.section.history": ["聊天记录", "Chat History"],
  "settings.theme": ["主题", "Theme"],
  "settings.themeDark": ["深色模式", "Dark"],
  "settings.themeLight": ["浅色模式", "Light"],
  "settings.accent": ["强调色", "Accent Color"],
  "settings.langAuto": ["跟随系统", "Follow System"],
  "settings.langZh": ["简体中文", "简体中文"],
  "settings.langEn": ["English", "English"],
  "settings.history.manage": ["管理", "Manage"],
  "settings.history.hint": ["清理后数据库会自动压缩，释放磁盘空间。", "The database compacts itself after a clear, freeing disk space."],
  // About + secure auto-update (V1 spec §6.3)
  "settings.about.title": ["关于", "About"],
  "settings.about.version": ["当前版本 {version}", "Current version {version}"],
  "update.check": ["检查更新", "Check for updates"],
  "update.checking": ["正在检查更新…", "Checking for updates…"],
  "update.none": ["已是最新版本", "You're on the latest version"],
  "update.available": ["发现新版本 {version}", "Version {version} is available"],
  "update.download": ["下载更新", "Download update"],
  "update.downloading": ["正在下载 {received} / {total}", "Downloading {received} / {total}"],
  "update.ready": ["新版本 {version} 已下载并通过校验", "Version {version} is downloaded and verified"],
  "update.install": ["安装", "Install"],
  "update.later": ["稍后", "Later"],
  "update.error.network": ["暂时无法连接更新服务，请稍后重试", "Couldn't reach the update service. Try again later."],
  "update.error.expired": ["更新信息已过期，请检查系统时间后重试", "The update info has expired. Check your system clock and try again."],
  "update.error.manifest": ["更新信息未通过校验，已忽略", "The update info failed verification and was ignored."],
  "update.error.download": ["下载失败或校验未通过，请重试", "The download failed or didn't verify. Try again."],
  "update.error.busy": ["已有更新任务在进行", "An update is already in progress"],
  "update.error.nothing": ["还没有已校验的安装包", "No verified installer yet"],
  "update.error.open": ["无法打开安装包", "Couldn't open the installer"],
  // A code this build has no line for (ruling R5). Never the raw string.
  "update.error.generic": ["更新暂时不可用，请稍后重试", "Updates are unavailable right now. Try again later."],
  "settings.close": ["完成", "Done"],
  // MyQr modal
  "qrModal.title": ["我的身份名片", "My Identity Card"],
  "qrModal.desc": [
    "将名片发送给好友，对方导入后即可与您建立端到端加密聊天。",
    "Share this card with a friend so they can connect with you over end-to-end encrypted chat.",
  ],
  "qrModal.failed": [
    "身份名片暂时生成不了，请稍后重试。",
    "The identity card could not be generated right now. Please try again in a moment.",
  ],
  "qrModal.tierShort": ["短期名片 · 7 天", "Short-term · 7 days"],
  "qrModal.tierLong": ["长期名片 · 1 年", "Long-term · 1 year"],
  "qrModal.descShort": [
    "适合日常出示。7 天后失效，需要时再生成。",
    "For everyday use. Expires in 7 days; make a new one when you need one.",
  ],
  "qrModal.descLong": ["适合印在名片或放在主页。1 年后失效。", "For printed cards or your homepage. Expires in 1 year."],
  "qrModal.validUntil": ["有效期至 {date}", "Valid until {date}"],
  // Groups (V1.2)
  "group.titleCount": ["{name} ({count})", "{name} ({count})"],
  "group.create.title": ["发起群聊", "New group"],
  "group.create.nameLabel": ["群名称", "Group name"],
  "group.create.defaultName": ["新的群聊", "New group"],
  "group.create.membersLabel": ["选择成员", "Members"],
  "group.create.noContacts": ["还没有已建立的联系人，先去添加联系人吧。", "No established contacts yet — add a contact first."],
  "group.create.submit": ["创建", "Create"],
  "group.create.creating": ["创建中…", "Creating…"],
  "group.pick.title": ["邀请成员", "Invite members"],
  "group.pick.submit": ["邀请", "Invite"],
  "group.pick.none": ["没有可邀请的联系人", "Nobody left to invite"],
  "group.invite.cardTitle": ["群聊邀请", "Group invite"],
  "group.invite.by": ["{name} 邀请你加入「{group}」", "{name} invited you to \"{group}\""],
  "group.invite.join": ["加入群聊", "Join group"],
  "group.invite.ignore": ["忽略", "Ignore"],
  "group.invite.requested": ["已向群主申请，等待处理…", "Requested — waiting for the owner…"],
  "group.invite.cancel": ["取消申请", "Cancel request"],
  "group.invite.joined": ["已加入群聊", "You joined the group"],
  "group.invite.open": ["打开群聊", "Open group"],
  "group.invite.declined": ["你已忽略这条邀请", "You ignored this invite"],
  "group.invite.unresponsive": ["群主暂未响应，可取消申请", "The owner has not responded; you can cancel the request"],
  "group.invite.working": ["处理中…", "Working…"],
  "group.header.e2ee": ["端到端加密群聊", "End-to-end encrypted group"],
  "group.notice.you": ["你", "You"],
  "group.notice.created": ["{actor}创建了群聊", "{actor} created the group"],
  "group.notice.joined": ["{actor}加入了群聊", "{actor} joined"],
  "group.notice.left": ["{actor}退出了群聊", "{actor} left"],
  "group.notice.removed": ["{actor}移出了一位成员", "{actor} removed a member"],
  "group.notice.renamed": ["{actor}修改了群名", "{actor} renamed the group"],
  "group.notice.renamedTo": ["{actor}将群名改为「{to}」", "{actor} renamed the group to \"{to}\""],
  "group.notice.renamedFrom": ["{actor}将群名由「{from}」改为「{to}」", "{actor} renamed the group from \"{from}\" to \"{to}\""],
  "group.notice.dissolved": ["{actor}解散了群聊", "{actor} dissolved the group"],
  "group.details.title": ["群聊详情", "Group details"],
  "group.details.members": ["成员", "Members"],
  "group.details.owner": ["群主", "Owner"],
  "group.details.me": ["我", "You"],
  "group.details.invite": ["邀请成员", "Invite members"],
  "group.details.kick": ["移出群聊", "Remove from group"],
  "group.details.kickTitle": ["移出 {name}？", "Remove {name}?"],
  "group.details.kickBody": [
    "移出后将轮换群密钥与路由，对方无法再看到此群的消息。",
    "The group key and route rotate; they cannot read this group any more.",
  ],
  "group.details.leave": ["退出群聊", "Leave group"],
  "group.details.leaveTitle": ["退出群聊？", "Leave the group?"],
  "group.details.leaveBody": [
    "退出后不再收到此群消息，群主将轮换群密钥与路由。本机聊天记录保留。",
    "You stop receiving this group's messages and the owner rotates the key and route. The history stays on this device.",
  ],
  "group.details.dissolve": ["解散群聊", "Dissolve group"],
  "group.details.dissolveTitle": ["解散群聊？", "Dissolve the group?"],
  "group.details.dissolveBody": [
    "所有成员将被移出，群无法恢复。本机聊天记录保留。",
    "Every member is removed and the group is gone for good. The history stays on this device.",
  ],
  "group.removed.kicked": ["你已被移出此群聊", "You were removed from this group"],
  "group.removed.dissolved": ["群主已解散群聊", "The owner dissolved the group"],
  "group.error.failed": ["操作没有完成，请重试。", "That did not go through. Try again."],
  "group.error.invalidGroupName": ["群名称需为 1–24 个字符。", "A group name is 1–24 characters."],
  "group.error.groupFull": ["群成员已满（100 人）。", "The group is full (100 members)."],
  "group.error.notOwner": ["只有群主可以这样做。", "Only the owner can do that."],
  "group.error.alreadyMember": ["对方已经在群里了。", "They are already in the group."],
  "group.error.groupRemoved": ["你已不在此群聊中。", "You are no longer in this group."],
  "group.error.ownerLeave": ["群主不能退出群聊，可以改为解散群聊。", "The owner cannot leave; dissolve the group instead."],
  "group.error.noRelays": ["还没有连上中继，请稍后再试。", "No relay is connected yet. Try again in a moment."],
  "group.error.notFound": ["这个会话已不在列表中，列表已刷新。", "This conversation is gone; the list was refreshed."],
  // --- Inline media (V1.3) ---
  "media.error.tooLarge": ["内容超过大小上限，无法发送", "This file is too large to send"],
  "media.error.invalid": ["这个文件无法作为图片或语音发送", "This file cannot be sent as a picture or voice message"],
  "media.error.unreadable": ["无法读取这张图片", "This picture cannot be read"],
  "media.error.stickerTooLarge": ["这张图压不到 48 KB 以内，无法收藏", "This picture cannot be compressed below 48 KB"],
  "media.error.gone": ["内容已不在，请刷新后重试", "This item is no longer available"],
  "media.error.saveFailed": ["保存失败，请换个位置重试", "Could not save the file, try another location"],
  "media.error.invalidPath": ["请选择有效的保存位置", "Choose a valid location"],
  "media.error.failed": ["操作没有完成，请重试。", "That didn't work. Please try again."],
  "media.placeholder.gone": ["内容已不在", "No longer available"],
  "media.notice.compressing": ["正在处理图片…", "Processing the picture…"],
  "media.notice.stickerAdded": ["已收藏", "Added to stickers"],
  "media.notice.stickerExists": ["已在表情包中", "Already in your stickers"],
  "media.notice.saved": ["已保存到所选位置", "Saved to the chosen location"],
  "voice.error.unsupported": ["当前系统版本不支持录音", "Voice messages are not supported on this system"],
  "voice.error.denied": ["未获得麦克风权限，请在系统设置中允许", "Microphone access was denied — allow it in the system settings"],
  "voice.error.noDevice": ["没有找到麦克风", "No microphone was found"],
  "voice.error.failed": ["录音失败，请重试", "Recording failed, please try again"],
  "voice.error.tooShort": ["说话时间太短", "The recording is too short"],
  "voice.play": ["播放", "Play"],
  "voice.pause": ["停止", "Stop"],
  "voice.cancel": ["取消", "Cancel"],
  "chats.preview.image": ["[图片]", "[Picture]"],
  "chats.preview.file": ["[文件]", "[File]"],
  "chats.preview.sticker": ["[表情]", "[Sticker]"],
  "chats.preview.voice": ["[语音]", "[Voice]"],
  // --- Files and original pictures (docs/15 §8.2). ---
  "chat.attach.tooltip": ["发送文件", "Send a file"],
  "chat.attach.pickFailed": ["没能打开文件选择框", "Could not open the file picker"],
  "chat.attach.preparing": ["正在处理文件…", "Preparing the file…"],
  "chat.attach.tooLarge": ["文件超过 20 MB，无法发送", "Files over 20 MB cannot be sent"],
  "chat.attach.gone": ["原文件已不在本机", "The original file is no longer on this device"],
  "chat.attach.invalid": ["这不是一个有效的文件，已停止接收", "This is not a valid file and it was not accepted"],
  "chat.file.uploading": ["上传中…", "Uploading…"],
  "chat.file.downloading": ["下载中…", "Downloading…"],
  "chat.file.ready": ["已就绪", "Ready"],
  "chat.file.expired": ["文件已过期", "This file has expired"],
  "chat.file.reason.unsupported": ["当前中继不支持文件传输", "The current relay does not support file transfer"],
  "chat.file.reason.relayFull": ["中继空间不足", "The relay is out of space"],
  "chat.file.reason.gone": ["文件已不在中继上，无法下载", "The file is no longer available from the relay"],
  "chat.file.reason.unauthorized": ["中继拒绝了这次传输", "The relay refused this transfer"],
  "chat.file.reason.failed": ["传输失败", "Transfer failed"],
  "chats.pictureTooltip": ["发送图片", "Send a picture"],
  "chats.micTooltip": ["录制语音", "Record a voice message"],
  "chats.micStopTooltip": ["结束并发送", "Stop and send"],
  "chats.recording": ["录音中", "Recording"],
  "paste.hint": ["Enter 发送，Esc 取消", "Enter to send, Esc to cancel"],
  "paste.cancel": ["取消", "Cancel"],
  "viewer.saveAs": ["另存为…", "Save as…"],
  "viewer.close": ["关闭", "Close"],
  "contextMenu.collectSticker": ["收藏为表情包", "Add to stickers"],
  "contextMenu.saveMedia": ["另存为…", "Save as…"],
  "stickers.tab.default": ["默认", "Default"],
  "stickers.tab.custom": ["自定义", "Custom"],
  "stickers.empty": ["在聊天中右键图片，选择“收藏为表情包”", "Right-click a picture in the chat and choose “Add to stickers”"],
  "stickers.remove": ["删除", "Remove"],
  "stickers.removeTitle": ["删除这个表情", "Remove this sticker"],
  "stickers.removeBody": ["已发出的表情消息不受影响。", "Sticker messages already sent are not affected."],
};

export function t(key: string, vars?: Record<string, string | number>): string {
  const pair = COPY[key];
  let text = pair === undefined ? key : (pair[effectiveLocale() === "en" ? 1 : 0] ?? pair[0]);
  if (vars) {
    for (const [k, v] of Object.entries(vars)) {
      text = text.replaceAll(`{${k}}`, String(v));
    }
  }
  return text;
}
