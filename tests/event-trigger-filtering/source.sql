-- Source database: one event trigger whose function lives in the excluded
-- schema, and one whose function lives in public.
create schema excluded_schema;

create function excluded_schema.excluded_fn()
 returns event_trigger
 language plpgsql
as $$ begin null; end $$;

create event trigger "excluded_trigger"
         on ddl_command_start
    execute function excluded_schema.excluded_fn();

comment on event trigger "excluded_trigger" is 'source comment';

create function public.kept_fn()
 returns event_trigger
 language plpgsql
as $$ begin null; end $$;

create event trigger "kept_trigger"
         on ddl_command_end
    execute function public.kept_fn();

comment on event trigger "kept_trigger" is 'kept comment';

create table public.t(id int primary key);
insert into public.t values (1), (2), (3);
