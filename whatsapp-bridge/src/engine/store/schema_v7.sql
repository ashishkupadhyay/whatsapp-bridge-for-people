-- Version 7 (plan-09 performance, 2026-12-23). A step never changes after it shipped: add a version 8.

-- A downloaded video's first frame, made once by the app as a small JPEG beside it in the media folder
-- ("<file>.frame.jpg"): its size in bytes, 0 while there is none. It counts towards the folder's limit,
-- and it goes with its video (the limit, Free up space).
ALTER TABLE media ADD COLUMN frame_size INTEGER NOT NULL DEFAULT 0;