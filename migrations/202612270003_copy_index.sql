ALTER TABLE copy_jobs ADD COLUMN IF NOT EXISTS copy_index boolean NOT NULL DEFAULT true;
