-- A plugin connector ID can be longer than a built-in billing source.
ALTER TABLE partner_programs
    DROP CONSTRAINT partner_programs_sales_source_check,
    ADD CONSTRAINT partner_programs_sales_source_check CHECK (
        sales_source ~ '^[a-z0-9_]{0,40}$'
        OR sales_source ~ '^plugin_[a-z][a-z0-9_]{1,31}__[a-z][a-z0-9_]{1,31}$'
    );
