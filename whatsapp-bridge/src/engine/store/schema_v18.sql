-- Version 18 (plan-09 stage D3, 2026-12-27): message info. A step never changes after it shipped: add a version 19.

-- Who a user's own group message went to: the members when it was sent (F-MSG-08). A member who
-- joins later doesn't hold its ticks back, and message info lists these. Messages stored before this
-- step, or sent while the members weren't known, have none: then the members now count, as before.
CREATE TABLE recipient (
  msg_id    INTEGER NOT NULL REFERENCES message (msg_id) ON DELETE CASCADE,
  person_id INTEGER NOT NULL,
  PRIMARY KEY (msg_id, person_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX recipient_person ON recipient (person_id);