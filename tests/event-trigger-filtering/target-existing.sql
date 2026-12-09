-- Target database that already has an event trigger with the same name as the
-- source one, with its own function and a different owner.
create role trigger_owner superuser;

create schema excluded_schema;

create function excluded_schema.excluded_fn()
 returns event_trigger
 language plpgsql
as $$ begin null; /* target version */ end $$;

create event trigger "excluded_trigger"
         on ddl_command_start
    execute function excluded_schema.excluded_fn();

alter event trigger "excluded_trigger" owner to trigger_owner;
comment on event trigger "excluded_trigger" is 'target comment';
