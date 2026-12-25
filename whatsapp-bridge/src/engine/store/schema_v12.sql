-- Version 12 (plan-09 C5, 2026-12-25). A step never changes after it shipped: add a version 13.

-- Starts in a row that ended before a history chunk's next commit (`ingest::history::MAX_STARTS`).
-- `tries` counts only failures from now on. Each start used to count, so three closes in a row before
-- a chunk's first commit gave it up for good (C5): such a chunk gets another chance.
ALTER TABLE history_chunk ADD COLUMN starts INTEGER NOT NULL DEFAULT 0;
UPDATE history_chunk SET tries = 0;
-- A chat without messages takes the newest notice the phone shows as a line (`batch::LINE_NOTICES`,
-- copied here as it was on 25 Dec). Chats that hadn't changed since that rule came had no line (C5
-- retest: archived groups whose newest rows say who changed their number, left or was removed).
UPDATE chat SET last_msg_id = (
    SELECT m.msg_id FROM message AS m WHERE m.chat_id = chat.chat_id AND m.kind = 16 AND m.deleted_for_me = 0
      AND json_extract(m.details, '$.type') IN ('GROUP_CREATE', 'GROUP_CHANGE_SUBJECT', 'GROUP_CHANGE_ICON', 'GROUP_CHANGE_DESCRIPTION',
        'GROUP_PARTICIPANT_ADD', 'GROUP_PARTICIPANT_REMOVE', 'GROUP_PARTICIPANT_LEAVE', 'GROUP_PARTICIPANT_INVITE',
        'GROUP_PARTICIPANT_LINKED_GROUP_JOIN', 'GROUP_PARTICIPANT_ADD_REQUEST_JOIN', 'GROUP_PARTICIPANT_ACCEPT',
        'GROUP_PARTICIPANT_PROMOTE', 'GROUP_PARTICIPANT_DEMOTE', 'GROUP_PARTICIPANT_CHANGE_NUMBER', 'INDIVIDUAL_CHANGE_NUMBER',
        'CHANGE_EPHEMERAL_SETTING', 'CHANGE_USERNAME', 'PINNED_MESSAGE_IN_CHAT',
        'create', 'subject', 'description', 'icon', 'add', 'remove', 'promote', 'demote', 'left', 'joined', 'joined_link',
        'changed_number', 'ephemeral', 'pinned')
    ORDER BY m.ts_ms DESC, m.msg_id DESC LIMIT 1)
WHERE last_msg_id IS NULL;
