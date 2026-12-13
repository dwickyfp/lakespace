DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM lakespace_engine.table_clones) THEN
        RAISE EXCEPTION 'tables made with CLONE require migration 0040';
    END IF;
END $$;
DROP TABLE lakespace_engine.table_clones;
