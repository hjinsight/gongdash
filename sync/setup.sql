-- Supabase 대시보드 > SQL Editor 에서 한 번 실행하세요.
-- 테이블은 직접 접근을 막고(RLS 정책 없음), 아래 두 함수로만 읽고 씁니다.
create table if not exists fav_lists (
  name text primary key check (char_length(name) between 1 and 50),
  pass_hash text not null,
  ids jsonb not null,
  updated_at timestamptz not null default now()
);
alter table fav_lists enable row level security;

create or replace function save_list(p_name text, p_hash text, p_ids jsonb)
returns text language plpgsql security definer set search_path = public as $$
declare h text;
begin
  if jsonb_typeof(p_ids) <> 'array' or jsonb_array_length(p_ids) > 500 then return 'invalid'; end if;
  select pass_hash into h from fav_lists where name = p_name;
  if not found then
    insert into fav_lists(name, pass_hash, ids) values (p_name, p_hash, p_ids);
    return 'created';
  elsif h = p_hash then
    update fav_lists set ids = p_ids, updated_at = now() where name = p_name;
    return 'updated';
  end if;
  return 'denied';
end $$;

create or replace function load_list(p_name text, p_hash text)
returns jsonb language plpgsql security definer set search_path = public as $$
declare r fav_lists;
begin
  select * into r from fav_lists where name = p_name;
  if not found then return jsonb_build_object('status','none'); end if;
  if r.pass_hash <> p_hash then return jsonb_build_object('status','denied'); end if;
  return jsonb_build_object('status','ok','ids',r.ids);
end $$;

revoke all on function save_list(text,text,jsonb), load_list(text,text) from public;
grant execute on function save_list(text,text,jsonb), load_list(text,text) to anon;
