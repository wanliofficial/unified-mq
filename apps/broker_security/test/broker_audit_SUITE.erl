%% @doc S13 Gate: the tamper-evident security-event audit trail.
%%
%% `broker_security_audit_SUITE' pins the S6/Gate checklist for *security events*
%% (auth, authz-deny, revoke, admin.action, config.boot). Each case is written as
%% an attacker or a careless operator would try to defeat the trail:
%%
%%   1. **Chain integrity** -- `N' events hash-link; verify reports all `N' with
%%      every `prev' matching the prior `hash'.
%%   2. **Tamper** -- flip one byte in a middle line: `verify' names that `seq' and
%%      `hash_mismatch'.
%%   3. **Deletion** -- remove a middle line: the next line's `prev' no longer
%%      matches, `chain_break' at the line after the gap.
%%   4. **Reorder** -- swap two adjacent lines: the swapped line's `prev' points at
%%      a hash that is now two lines ahead, `chain_break'.
%%   5. **Forgery** -- rewrite a line's content but keep its (now-stale) `sig':
%%      the recomputed hash no longer matches, `hash_mismatch'. And a line whose
%%      `hash' is correct but whose `sig' was replaced is `bad_signature'.
%%   6. **Legacy tolerance** -- pre-chain lines (the old config-audit format) are
%%      counted, not failed: the chain starts at the first line that carries
%%      `seq'.
%%   7. **Back-pressure** -- a full buffer drops the record and counts it, never
%%      blocks the caller.
%%   8. **emit is total** -- a missing buffer, a non-map, a dead writer: `emit/1'
%%      always returns `ok' in bounded time.
%%   9. **Restart continuity** -- a writer restart continues the chain from the
%%      file tail instead of starting a fresh, unlinked one.
%%  10. **Admin surface** -- `/api/v1/audit/pubkey' returns the key, and the
%%      verify route reports intact vs tampered.
%%
%% The whole point of the module is that the *hot path never blocks and the
%% broker never falls over*, so cases 7 and 8 assert exactly that: a dead writer
%% or a full buffer must not turn `emit/1' into anything but `ok'.
-module(broker_audit_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("kernel/include/file.hrl").

all() ->
    [chain_links_and_verifies,
     tampered_byte_is_detected,
     deleted_line_breaks_the_chain,
     reordered_lines_break_the_chain,
     forged_content_is_detected,
     bad_signature_is_detected,
     legacy_prefix_is_tolerated,
     full_buffer_drops_and_counts,
     emit_is_total_under_every_failure,
     restart_continues_the_chain,
     persisted_key_survives_restart,
     persist_key_disabled_stays_ephemeral,
     rotation_keeps_old_entries_verifiable,
     rotation_tolerates_missing_trailing_newline,
     rotation_is_refused_for_a_configured_key,
     rotation_is_refused_when_not_persisted,
     concurrent_emit_and_drain_lose_no_events,
     admin_pubkey_and_verify_routes,
     anchored_verify_rejects_a_forged_trail,
     write_failure_keeps_the_chain_contiguous].

-define(DIR, "audit_suite").
%% A fixed 32-byte seed so signatures are reproducible within a testcase; the
%% real deployment uses a configured or generated key, but the tests only care
%% that verify accepts a good signature and rejects a bad one.
-define(SEED_B64,
        "MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDA=").

init_per_suite(Config) ->
    ok = filelib:ensure_dir(filename:join(["/tmp/opencode", ?DIR, "x"])),
    [{dir, filename:join(["/tmp/opencode", ?DIR])} | Config].

end_per_suite(_Config) ->
    _ = file:del_dir_r(filename:join(["/tmp/opencode", ?DIR])),
    ok.

init_per_testcase(_Case, Config) ->
    Dir = ?config(dir, Config),
    SavedDataDir = application:get_env(broker_storage, data_dir, undefined),
    SavedEnabled = application:get_env(broker_audit, enabled, undefined),
    SavedPriv = application:get_env(broker_audit, private_key, undefined),
    SavedKeyFile = application:get_env(broker_audit, key_file, undefined),
    SavedPersist = application:get_env(broker_audit, persist_key, undefined),
    %% A unique file per testcase so chains never bleed across cases; point the
    %% module at a clean slate in init, restore in cleanup.
    File = unique_name(),
    ok = filelib:ensure_dir(filename:join([Dir, "x"])),
    application:set_env(broker_storage, data_dir, Dir),
    application:set_env(broker_audit, file, File),
    application:set_env(broker_audit, enabled, true),
    application:set_env(broker_audit, private_key, ?SEED_B64),
    ok = broker_audit:init(),
    %% `reset/0' also tells a live writer to re-read the chain head, so a writer
    %% inherited from another suite in the same CT node (whose in-memory cursor
    %% was computed from ITS file) restarts this case's chain at seq 1 instead of
    %% appending seq 31+ to a fresh file and tripping `verify'.
    ok = broker_audit:reset(),
    [{file, File}, {saved_data_dir, SavedDataDir},
     {saved_enabled, SavedEnabled}, {saved_priv, SavedPriv},
     {saved_key_file, SavedKeyFile}, {saved_persist, SavedPersist} | Config].

end_per_testcase(_Case, Config) ->
    stop_writer(),
    ok = broker_audit:reset(),
    restore_env(broker_storage, data_dir, ?config(saved_data_dir, Config)),
    restore_env(broker_audit, enabled, ?config(saved_enabled, Config)),
    restore_env(broker_audit, private_key, ?config(saved_priv, Config)),
    restore_env(broker_audit, key_file, ?config(saved_key_file, Config)),
    restore_env(broker_audit, persist_key, ?config(saved_persist, Config)),
    ok.

restore_env(_App, _Key, undefined) ->
    application:unset_env(_App, _Key);
restore_env(App, Key, Value) ->
    application:set_env(App, Key, Value).

%%%_* Helpers ---------------------------------------------------------------

%% Start a writer if one is not already up. In a plain CT node the broker_security
%% application is usually NOT started (these cases do not need it), so the writer
%% is brought up directly; if some other suite left it running we reuse it.
ensure_writer() ->
    case whereis(broker_audit) of
        Pid when is_pid(Pid) ->
            case is_process_alive(Pid) of
                true -> Pid;
                false -> start_fresh_writer()
            end;
        undefined ->
            start_fresh_writer()
    end.

start_fresh_writer() ->
    case broker_audit:start_link() of
        {ok, Pid} ->
            unlink(Pid),
            Pid;
        {error, {already_started, Pid}} ->
            unlink(Pid),
            Pid
    end.

stop_writer() ->
    case whereis(broker_audit) of
        undefined -> ok;
        Pid ->
            Ref = erlang:monitor(process, Pid),
            unlink(Pid),
            gen_server:stop(Pid, normal, 2000),
            receive {'DOWN', Ref, process, Pid, _} -> ok
            after 2000 -> demonitor(Ref, [flush]), ok end
    end.

%% Emit `N' events synchronously (flush drains them).
emit_n(N) ->
    ensure_writer(),
    [broker_audit:emit(#{type => 'auth.failure',
                         result => error, reason => probe, n => I})
     || I <- lists:seq(1, N)],
    ok = broker_audit:flush(),
    ok.

%% Emit without flushing so we can inspect the buffer directly.
emit_to_buffer(Map) ->
    ensure_writer(),
    broker_audit:emit(Map).

audit_path() ->
    {ok, DataDir} = application:get_env(broker_storage, data_dir),
    {ok, File} = application:get_env(broker_audit, file),
    filename:join(DataDir, File).

unique_name() ->
    ["audit_", integer_to_list(erlang:unique_integer([positive])), ".log"].

read_lines() ->
    {ok, Bin} = file:read_file(audit_path()),
    [L || L <- binary:split(Bin, <<"\n">>, [global]), L =/= <<>>].

decode_line(Line) ->
    json:decode(Line).

write_lines(Lines) ->
    Body = binary_join(Lines, $\n),
    ok = file:write_file(audit_path(), [Body, $\n]).

binary_join([], _Sep) -> <<>>;
binary_join([H | T], Sep) ->
    lists:foldl(fun(E, Acc) -> <<Acc/binary, Sep, E/binary>> end, H, T).

%%%_* 1. Chain integrity ----------------------------------------------------

chain_links_and_verifies(_Config) ->
    _Path = emit_n(5),
    #{ok := true, entries := 5, legacy := 0} = broker_audit:verify(),
    %% Every line's prev equals the previous line's hash; the first is genesis.
    Lines = read_lines(),
    5 = length(Lines),
    assert_chain(Lines),
    ok.

assert_chain([]) -> ok;
assert_chain([First | Rest]) ->
    #{<<"prev">> := <<"genesis">>, <<"hash">> := H0} = decode_line(First),
    assert_chain_rest(Rest, H0).

assert_chain_rest([], _Prev) -> ok;
assert_chain_rest([Line | Rest], Prev) ->
    Rec = decode_line(Line),
    #{<<"prev">> := Prev, <<"hash">> := H} = Rec,
    assert_chain_rest(Rest, H).

%%%_* 2. Tamper -------------------------------------------------------------

tampered_byte_is_detected(_Config) ->
    _Path = emit_n(5),
    Lines = read_lines(),
    %% Flip one hex digit in the middle line's hash field value.
    Middle = lists:nth(3, Lines),
    Tampered = flip_one_char(Middle),
    ok = write_lines(replace_at(Lines, 3, Tampered)),
    #{ok := false, tampered_at := 3, reason := hash_mismatch} =
        broker_audit:verify(),
    ok.

%%%_* 3. Deletion -----------------------------------------------------------

deleted_line_breaks_the_chain(_Config) ->
    _Path = emit_n(5),
    Lines = read_lines(),
    %% Delete the third line. The fourth line's prev pointed at the (now gone)
    %% third line's hash, so the break surfaces at seq 4.
    Kept = [L || {I, L} <- lists:zip(lists:seq(1, 5), Lines), I =/= 3],
    ok = write_lines(Kept),
    #{ok := false, tampered_at := 4, reason := chain_break} =
        broker_audit:verify(),
    ok.

%%%_* 4. Reorder ------------------------------------------------------------

reordered_lines_break_the_chain(_Config) ->
    _Path = emit_n(5),
    Lines = read_lines(),
    %% Swap lines 2 and 3. Line 3 now sits at position 2: its prev points at
    %% line 1's hash, which *does* match the running prev (line 1), so position 2
    %% passes. Line 2 now sits at position 3: its prev points at line 1's hash
    %% but the running prev is line 3's hash -- a mismatch, reported at seq 3.
    [L1, L2, L3, L4, L5] = Lines,
    ok = write_lines([L1, L3, L2, L4, L5]),
    #{ok := false, tampered_at := 3, reason := chain_break} =
        broker_audit:verify(),
    ok.

%%%_* 5. Forgery ------------------------------------------------------------

%% An attacker rewrites a line's *content* (e.g. to hide a denied action) but
%% cannot recompute a valid hash without the chain. Even keeping the old sig, the
%% recomputed hash no longer matches the stored one.
forged_content_is_detected(_Config) ->
    _Path = emit_n(4),
    Lines = read_lines(),
    Target = lists:nth(3, Lines),
    Rec = decode_line(Target),
    %% Claim the event was an allow instead of a deny.
    Forged = Rec#{<<"result">> => <<"allow">>},
    Line = iolist_to_binary(json:encode(Forged)),
    ok = write_lines(replace_at(Lines, 3, Line)),
    #{ok := false, tampered_at := 3, reason := hash_mismatch} =
        broker_audit:verify(),
    ok.

%% If an attacker recomputes the hash but cannot sign it (no private key), the
%% If an attacker rewrites a line AND recomputes a valid hash but cannot sign it
%% with the node key (they lack the private key), the signature check catches it.
%% We build a line whose hash is internally consistent -- so `hash_mismatch' does
%% NOT fire -- but whose sig was produced by a different (attacker) key.
bad_signature_is_detected(_Config) ->
    _Path = emit_n(4),
    Lines = read_lines(),
    Target = lists:nth(3, Lines),
    Rec = decode_line(Target),
    %% Recompute the hash the way the writer would, from the record minus hash/sig.
    WithoutSecrets = maps:without([<<"hash">>, <<"sig">>], Rec),
    Wire = broker_audit_wire(WithoutSecrets),
    GoodHash = binary:encode_hex(
                 crypto:hash(sha256, term_to_binary(Wire, [{minor_version, 2}])),
                 lowercase),
    %% Sign that hash with an attacker-generated key, not the node's key.
    {_APub, APriv} = crypto:generate_key(eddsa, ed25519),
    BadSig = binary:encode_hex(
               crypto:sign(eddsa, none, binary:decode_hex(GoodHash), [APriv, ed25519]),
               lowercase),
    Forged = Rec#{<<"hash">> => GoodHash, <<"sig">> => BadSig},
    Line = iolist_to_binary(json:encode(Forged)),
    ok = write_lines(replace_at(Lines, 3, Line)),
    #{ok := false, tampered_at := 3, reason := bad_signature} =
        broker_audit:verify(),
    ok.

%% Mirror of broker_audit's wire/1 normalisation, for building an attacker line
%% the verifier will hash identically (binary keys, atom->binary, drop non-JSON).
broker_audit_wire(Term) when is_map(Term) ->
    maps:from_list([{wire_key(K), broker_audit_wire(V)}
                    || {K, V} <- maps:to_list(Term), json_safe(V)]);
broker_audit_wire(Term) when is_list(Term) ->
    [broker_audit_wire(V) || V <- Term];
broker_audit_wire(Term) when is_atom(Term) -> atom_to_binary(Term, utf8);
broker_audit_wire(Term) when is_binary(Term); is_number(Term) -> Term;
broker_audit_wire(_) -> null.

wire_key(K) when is_atom(K) -> atom_to_binary(K, utf8);
wire_key(K) when is_binary(K) -> K;
wire_key(K) when is_integer(K) -> integer_to_binary(K);
wire_key(K) -> iolist_to_binary(io_lib:format("~p", [K])).

json_safe(V) ->
    not (is_pid(V) orelse is_reference(V) orelse is_function(V) orelse is_port(V)).

%%%_* 6. Legacy tolerance ---------------------------------------------------

legacy_prefix_is_tolerated(_Config) ->
    %% Seed the file with a pre-chain line (the old config-audit shape: a hash and
    %% a snapshot but no seq/prev/sig). verify must count it, not fail on it.
    Legacy = iolist_to_binary(
               json:encode(#{<<"hash">> => <<"abc">>,
                             <<"snapshot">> => #{<<"a">> => 1}})),
    ok = file:write_file(audit_path(), [Legacy, $\n]),
    %% Now emit two chain events; the writer must start a fresh chain after the
    %% legacy line and verify must pass with legacy = 1.
    _Path = emit_n(2),
    #{ok := true, entries := 2, legacy := 1} = broker_audit:verify(),
    ok.

%%%_* 7. Back-pressure ------------------------------------------------------

full_buffer_drops_and_counts(_Config) ->
    %% No writer here: emit straight into the bare ring buffer so nothing drains
    %% it. The cap is ?BUF_MAX (10000). Fill it exactly, then one more must be
    %% dropped and counted, while emit still returns ok. reset() in init zeroed
    %% the counter, so the count is exact.
    without_writer(fun() ->
        Max = 10000,
        [broker_audit:emit(#{type => 'auth.failure', result => error, n => N})
         || N <- lists:seq(1, Max)],
        ok = broker_audit:emit(#{type => 'auth.failure', result => error,
                                 n => overflow}),
        ?assertEqual(1, broker_audit:dropped())
    end).

%%%_* 8. emit totality ------------------------------------------------------

emit_is_total_under_every_failure(_Config) ->
    %% Non-map input: a no-op, never a crash, even with no writer running.
    ok = broker_audit:emit(not_a_map),
    ok = broker_audit:emit(<<"a string">>),
    ok = broker_audit:emit(42),
    %% A map with no writer draining: emit lands in the buffer and returns ok.
    %% Nothing is lost and nothing blocks -- the writer is not on the hot path.
    without_writer(fun() ->
        ok = broker_audit:reset(),
        ok = broker_audit:emit(#{type => 'authz.deny', result => deny}),
        ?assertEqual(1, buffered_count())
    end),
    %% A missing buffer table must also be tolerated: a caller that fires before
    %% `init/0' ran (or after a test deleted the table) must not get an exception
    %% out of an auth path. This is the fail-safe `broker_admission' posture.
    without_writer(fun() ->
        Deleted = try ets:delete(broker_audit_buffer), true catch _:_ -> false end,
        ?assert(Deleted),
        ok = broker_audit:emit(#{type => 'authz.deny', result => deny})
    end),
    %% Restore the buffer for the rest of the suite.
    ok = broker_audit:init(),
    ok.

%% Run `Fun' with the audit writer paused (if one is running), so the bare ring
%% buffer can be inspected without a concurrent drain. `sys:suspend' is used
%% rather than stopping the process: the writer may be a supervised child
%% (restart = permanent) and stopping it would race an immediate restart. A
%% writer we started ourselves is simply stopped. Both are restored in `after'.
without_writer(Fun) ->
    case whereis(broker_audit) of
        undefined ->
            Fun();
        Pid ->
            case is_process_alive(Pid) of
                true ->
                    ok = sys:suspend(Pid),
                    try Fun() after ok = sys:resume(Pid) end;
                false ->
                    Fun()
            end
    end.

%% Count what is sitting in the buffer right now (no writer draining it).
buffered_count() ->
    try ets:info(broker_audit_buffer, size)
    catch error:badarg -> 0 end.

%%%_* 9. Restart continuity -------------------------------------------------

restart_continues_the_chain(_Config) ->
    _Path = emit_n(3),
    %% Restart the writer. It must read the tail and continue at seq 4 with the
    %% last hash as prev, not restart a disconnected chain at seq 1.
    stop_writer(),
    ensure_writer(),
    ok = broker_audit:emit(#{type => 'auth.failure', result => error, seq_tag => 4}),
    ok = broker_audit:flush(),
    #{ok := true, entries := 4, legacy := 0} = broker_audit:verify(),
    %% seq must be monotonic 1..4 with no repeat.
    Seqs = [S || #{<<"seq">> := S} <- [decode_line(L) || L <- read_lines()]],
    ?assertEqual([1, 2, 3, 4], Seqs),
    ok.

%%%_* 9b. Key persistence ----------------------------------------------------

%% With no configured key the module now persists a freshly generated seed under
%% data_dir and reloads it on restart, so the trail still verifies under one key
%% across the restart boundary. (The old ephemeral behaviour left every restarted
%% chain unverifiable.)
persisted_key_survives_restart(Config) ->
    Dir = ?config(dir, Config),
    KeyFile = filename:join(Dir, "persist_test.key"),
    _ = file:delete(KeyFile),
    application:unset_env(broker_audit, private_key),
    application:set_env(broker_audit, persist_key, true),
    application:set_env(broker_audit, key_file, "persist_test.key"),
    stop_writer(),
    %% First boot: generate once, write it 0600.
    _P1 = ensure_writer(),
    Pub1 = broker_audit:pubkey(),
    ?assert(is_binary(Pub1)),
    ?assert(filelib:is_regular(KeyFile)),
    {ok, KB} = file:read_file(KeyFile),
    %% The persisted material is a base64 32-byte seed.
    32 = byte_size(base64:decode(string:trim(KB))),
    {ok, FI} = file:read_file_info(KeyFile),
    ?assertEqual(8#600, FI#file_info.mode band 8#777),
    ok = broker_audit:emit(#{type => 'auth.failure', result => error, tag => first}),
    ok = broker_audit:flush(),
    %% Second boot with the same file, still no configured key: same key.
    stop_writer(),
    _P2 = ensure_writer(),
    ?assertEqual(Pub1, broker_audit:pubkey()),
    ok = broker_audit:emit(#{type => 'authz.deny', result => deny, tag => second}),
    ok = broker_audit:flush(),
    %% The line written before the restart still verifies under the reloaded key.
    #{ok := true, entries := 2, legacy := 0} = broker_audit:verify(),
    ok.

%% Opt-out keeps the old ephemeral behaviour: no key file, a new key per boot, so
%% a restarted chain no longer verifies. This pins that the switch is honest and
%% demonstrates the exact boundary the default (persistence) removes.
persist_key_disabled_stays_ephemeral(Config) ->
    Dir = ?config(dir, Config),
    KeyFile = filename:join(Dir, "ephemeral_test.key"),
    _ = file:delete(KeyFile),
    application:unset_env(broker_audit, private_key),
    application:set_env(broker_audit, persist_key, false),
    application:set_env(broker_audit, key_file, "ephemeral_test.key"),
    stop_writer(),
    _P1 = ensure_writer(),
    Pub1 = broker_audit:pubkey(),
    ?assertEqual(false, filelib:is_regular(KeyFile)),
    ok = broker_audit:emit(#{type => 'auth.failure', result => error}),
    ok = broker_audit:flush(),
    stop_writer(),
    _P2 = ensure_writer(),
    Pub2 = broker_audit:pubkey(),
    %% A different ephemeral key per boot...
    ?assertNotEqual(Pub1, Pub2),
    %% ...so the pre-restart line no longer verifies under the current key.
    ok = broker_audit:emit(#{type => 'authz.deny', result => deny}),
    ok = broker_audit:flush(),
    #{ok := false, tampered_at := 1, reason := bad_signature} = broker_audit:verify(),
    ok.

%%%_* 9c. Key rotation -------------------------------------------------------

%% Rotating signs new entries with a fresh key while every line written before
%% the rotation still verifies under the retained old key. The on-disk *record*
%% format is unchanged; only the managed key store grows a seed.
rotation_keeps_old_entries_verifiable(Config) ->
    Dir = ?config(dir, Config),
    KeyFile = filename:join(Dir, "rotate_test.key"),
    _ = file:delete(KeyFile),
    application:unset_env(broker_audit, private_key),
    application:set_env(broker_audit, persist_key, true),
    application:set_env(broker_audit, key_file, "rotate_test.key"),
    stop_writer(),
    _P = ensure_writer(),
    Pub1 = broker_audit:pubkey(),
    ?assertEqual([Pub1], broker_audit:pubkeys()),
    emit_n(2),
    {ok, Pub2} = broker_audit:rotate_key(),
    ?assertNotEqual(Pub1, Pub2),
    ?assertEqual(Pub2, broker_audit:pubkey()),
    ?assertEqual([Pub1, Pub2], broker_audit:pubkeys()),
    emit_n(2),
    %% The whole 4-line trail verifies: lines 1-2 under Pub1, 3-4 under Pub2.
    #{ok := true, entries := 4, legacy := 0} = broker_audit:verify(),
    %% The managed store now holds two seeds (oldest-to-newest).
    {ok, KB} = file:read_file(KeyFile),
    Lines = [L || L <- binary:split(KB, <<"\n">>, [global]), L =/= <<>>],
    ?assertEqual(2, length(Lines)),
    [?assertEqual(32, byte_size(base64:decode(string:trim(L)))) || L <- Lines],
    %% Verifying the whole file against *only* the new key must fail at the first
    %% (old-key) line -- proving the rotation actually changed the signing key.
    #{ok := false, tampered_at := 1, reason := bad_signature} =
        broker_audit:verify(audit_path(), Pub2),
    %% ...and against old+new it passes (the offline-verifier path).
    #{ok := true, entries := 4} = broker_audit:verify(audit_path(), [Pub1, Pub2]),
    %% A restart reloads both keys, keeps Pub2 active, and the trail still holds.
    stop_writer(),
    _P2 = ensure_writer(),
    ?assertEqual([Pub1, Pub2], broker_audit:pubkeys()),
    ?assertEqual(Pub2, broker_audit:pubkey()),
    #{ok := true, entries := 4, legacy := 0} = broker_audit:verify(),
    ok.

%% A managed key file whose last line lacks a trailing newline (an operator
%% edited it, a tool wrote it, or a crash left it partial) must not corrupt the
%% next rotation: appending must first re-establish the line boundary. With the
%% old `[append]' write, `seedA' + `seedB\n' would fuse into one undecodable
%% line, silently dropping the rotated *active* signing key on the next boot --
%% exactly the restart-verifiability gap #5 exists to guarantee.
rotation_tolerates_missing_trailing_newline(Config) ->
    Dir = ?config(dir, Config),
    KeyFile = filename:join(Dir, "rotate_no_nl.key"),
    _ = file:delete(KeyFile),
    Seed1 = <<1:256>>,
    Seed2 = <<2:256>>,
    B1 = base64:encode(Seed1),
    B2 = base64:encode(Seed2),
    %% Two valid seeds, no trailing newline after the second.
    ok = file:write_file(KeyFile, <<B1/binary, "\n", B2/binary>>),
    application:unset_env(broker_audit, private_key),
    application:set_env(broker_audit, persist_key, true),
    application:set_env(broker_audit, key_file, "rotate_no_nl.key"),
    stop_writer(),
    _P = ensure_writer(),
    P1 = b64_pub(Seed1),
    P2 = b64_pub(Seed2),
    ?assertEqual([P1, P2], broker_audit:pubkeys()),
    ?assertEqual(P2, broker_audit:pubkey()),
    {ok, P3} = broker_audit:rotate_key(),
    ?assertEqual([P1, P2, P3], broker_audit:pubkeys()),
    %% The store now holds three *distinct* newline-terminated seed lines; the
    %% first two are byte-identical to what we wrote, and the file ends in a
    %% newline so the next append stays clean.
    {ok, KB} = file:read_file(KeyFile),
    ?assertEqual($\n, binary:last(KB)),
    Lines = [L || L <- binary:split(KB, <<"\n">>, [global]), L =/= <<>>],
    ?assertEqual(3, length(Lines)),
    ?assertEqual([B1, B2], lists:sublist(Lines, 2)),
    [?assertEqual(32, byte_size(base64:decode(L))) || L <- Lines],
    %% The rotated key survives a restart -- the whole point of persistence.
    stop_writer(),
    _P2 = ensure_writer(),
    ?assertEqual([P1, P2, P3], broker_audit:pubkeys()),
    ?assertEqual(P3, broker_audit:pubkey()),
    ok.

%% The Ed25519 public key (base64) derived from a raw 32-byte seed.
b64_pub(Seed) ->
    {Pub, _Priv} = crypto:generate_key(eddsa, ed25519, Seed),
    base64:encode(Pub).

%% A key pinned by config is owned by config: rotation is refused rather than
%% silently diverging from what the next boot would load.
rotation_is_refused_for_a_configured_key(_Config) ->
    %% init_per_testcase pins private_key, so the writer boots "configured".
    _P = ensure_writer(),
    Pub1 = broker_audit:pubkey(),
    ?assertEqual({error, {not_rotatable, configured}}, broker_audit:rotate_key()),
    ?assertEqual(Pub1, broker_audit:pubkey()),
    ?assertEqual([Pub1], broker_audit:pubkeys()),
    ok.

%% With persistence off there is nowhere durable to record a new key, so rotation
%% is refused (an ephemeral rotation would be lost on the next boot).
rotation_is_refused_when_not_persisted(Config) ->
    Dir = ?config(dir, Config),
    _ = file:delete(filename:join(Dir, "rotate_off.key")),
    application:unset_env(broker_audit, private_key),
    application:set_env(broker_audit, persist_key, false),
    application:set_env(broker_audit, key_file, "rotate_off.key"),
    stop_writer(),
    _P = ensure_writer(),
    Pub1 = broker_audit:pubkey(),
    ?assertEqual({error, {not_rotatable, ephemeral}}, broker_audit:rotate_key()),
    ?assertEqual(Pub1, broker_audit:pubkey()),
    ok.

%%%_* 9d. Concurrent emit / drain --------------------------------------------

%% A drain must never lose an event a concurrent `emit/1' lands while the writer
%% is mid-drain. The old drain snapshotted the buffer with `ets:tab2list/1' and
%% then wiped it with `ets:delete_all_objects/1', so an event inserted into that
%% window was deleted without ever being written -- and without bumping
%% `dropped/0', so it vanished silently, defeating the tamper-evident guarantee.
%% This hammers N emitters concurrently with a tight flush loop and asserts every
%% event reached the file exactly once (count *and* uniqueness) with nothing
%% dropped. With the per-key-deletion fix `written =:= emitted' holds every run;
%% with the old `delete_all_objects' it lost 1-2 of 8000 in most runs.
concurrent_emit_and_drain_lose_no_events(_Config) ->
    _ = file:delete(audit_path()),
    %% The key source is irrelevant here -- only that the writer is draining.
    application:set_env(broker_audit, persist_key, false),
    stop_writer(),
    _P = ensure_writer(),
    %% Several rounds of (concurrent emit + drain), flushing between rounds so the
    %% buffer never nears ?BUF_MAX: many independent opportunities for an emit to
    %% land in the drain's tab2list/delete_all_objects window, so a regression is
    %% caught essentially every run, while the fixed code writes every event.
    Rounds = 5, N = 8, M = 500,
    Flag = atomics:new(1, []),
    atomics:put(Flag, 1, 1),
    %% The flusher is a separate process on a multi-scheduler node, so it
    %% maximizes drain cycles without starving the emitters (a tight flush loop
    %% inside this process would spin on instant `flush/0' replies and keep the
    %% emitters from ever running).
    Self = self(),
    Flusher = spawn(fun() -> flush_loop(Flag) end),
    MRef = erlang:monitor(process, Flusher),
    [begin
         [spawn(fun() ->
                        [broker_audit:emit(#{type => 'auth.failure', result => error,
                                              tag => tag(Round, P, I)})
                         || I <- lists:seq(1, M)],
                        Self ! {done, {Round, P}}
                end)
          || P <- lists:seq(1, N)],
         [receive {done, {Round, P}} -> ok
          after 30000 -> ct:fail({emitter_timeout, {Round, P}}) end
          || P <- lists:seq(1, N)],
         ok = broker_audit:flush()
     end
     || Round <- lists:seq(1, Rounds)],
    atomics:put(Flag, 1, 0),
    receive {'DOWN', MRef, process, Flusher, _} -> ok
    after 30000 -> ct:fail(flusher_timeout) end,
    ok = broker_audit:flush(),
    ?assertEqual(0, broker_audit:dropped()),
    Tags = read_tags(audit_path()),
    ?assertEqual(Rounds * N * M, length(Tags)),                    % nothing lost
    ?assertEqual(Rounds * N * M, length(lists:usort(Tags))),       % nothing duplicated
    ok.

tag(Round, P, I) ->
    <<"evt-", (integer_to_binary(Round))/binary, "-",
      (integer_to_binary(P))/binary, "-", (integer_to_binary(I))/binary>>.

%% Flush (the concurrent drain) until the test flips the flag.
flush_loop(Flag) ->
    case atomics:get(Flag, 1) of
        0 -> ok;
        1 -> _ = broker_audit:flush(), flush_loop(Flag)
    end.

read_tags(Path) ->
    {ok, Bin} = file:read_file(Path),
    Lines = [L || L <- binary:split(Bin, <<"\n">>, [global]), L =/= <<>>],
    [Tag || L <- Lines, #{<<"tag">> := Tag} <- [json:decode(L)]].

%%%_* 10. Admin surface -----------------------------------------------------
admin_pubkey_and_verify_routes(_Config) ->
    %% Boot the writer first so the routes read the configured key (a writer left
    %% over from another case would otherwise win until the first emit).
    _P = ensure_writer(),
    %% pubkey route returns the configured key. `handle/4' returns
    %% {Status, ContentType, Body}; decode the JSON body.
    {200, _, PubBody} = broker_admin_http:handle(
                          get, <<"/api/v1/audit/pubkey">>, #{}, <<>>),
    #{<<"pubkey">> := Pub} = json:decode(iolist_to_binary(PubBody)),
    ?assert(is_binary(Pub)),
    %% With a clean (empty) trail the verify route reports intact.
    {200, _, OkBody} = broker_admin_http:handle(
                          get, <<"/api/v1/audit/verify">>, #{}, <<>>),
    #{<<"ok">> := true} = json:decode(iolist_to_binary(OkBody)),
    %% Emit a real event, flush, and the route still reports intact.
    emit_n(3),
    {200, _, VBody} = broker_admin_http:handle(
                         get, <<"/api/v1/audit/verify">>, #{}, <<>>),
    #{<<"ok">> := true, <<"entries">> := 3} =
        json:decode(iolist_to_binary(VBody)),
    %% Tamper the file on disk; the route now reports 409 with tampered_at.
    Lines = read_lines(),
    Bad = flip_one_char(lists:nth(2, Lines)),
    ok = write_lines(replace_at(Lines, 2, Bad)),
    {409, _, BadBody} = broker_admin_http:handle(
                           get, <<"/api/v1/audit/verify">>, #{}, <<>>),
    #{<<"ok">> := false, <<"tampered_at">> := 2} =
        json:decode(iolist_to_binary(BadBody)),
    %% `/pubkeys' mirrors the single configured key; a config-pinned key cannot be
    %% rotated (409), and `/rotate' only accepts POST (405 otherwise).
    {200, _, KeysBody} = broker_admin_http:handle(
                           get, <<"/api/v1/audit/pubkeys">>, #{}, <<>>),
    #{<<"pubkeys">> := [Pub]} = json:decode(iolist_to_binary(KeysBody)),
    {409, _, RotBody} = broker_admin_http:handle(
                          post, <<"/api/v1/audit/rotate">>, #{}, <<>>),
    #{<<"error">> := _} = json:decode(iolist_to_binary(RotBody)),
    {405, _, _} = broker_admin_http:handle(
                    get, <<"/api/v1/audit/rotate">>, #{}, <<>>),
    ok.

%%%_* 11. Anchored verification ----------------------------------------------

%% `verify/0' checks a trail against the node's *in-memory* retained keys, and
%% when the module carries no key (never started / reset) it deliberately skips
%% the signature check -- so it can report a forged trail "intact". The admin
%% verify route must not be fooled by that: `verify_anchored/0' derives the
%% trusted key set from the durable `<data_dir>/*.key' store and always checks a
%% signature (or reports `no_trusted_key'). This case proves the anchor is real:
%%   1. a line signed by a key the node never held is genuinely well-signed
%%      (it verifies when that key is supplied explicitly), so any rejection
%%      below is about *trust*, not a malformed line;
%%   2. with a trusted key on disk, anchored verification rejects it --
%%      `bad_signature' -- while the bare `verify/0' (no live key) vacuously
%%      accepts it, the exact false-"ok" the route used to return;
%%   3. materialising the attacker's seed under the data dir flips anchored
%%      verification to accept, so the anchor really is data-dir trust;
%%   4. the route, wired to the anchored verifier, answers 409 for the forged
%%      live trail instead of the old 200.
anchored_verify_rejects_a_forged_trail(Config) ->
    Dir = ?config(dir, Config),
    ForgedPath = filename:join(Dir, "forged.log"),
    %% Attacker key: a fixed 32-byte seed the node never generates or persists.
    Seed = <<9:256>>,
    {Pub, Priv} = crypto:generate_key(eddsa, ed25519, Seed),
    PubB64 = base64:encode(Pub),
    Forged = broker_audit:signed_line(
               #{<<"seq">> => 1, <<"at">> => 1, <<"type">> => <<"forged">>,
                 <<"result">> => <<"deny">>, <<"prev">> => <<"genesis">>}, Priv),
    ok = file:write_file(ForgedPath, [Forged, $\n]),
    %% (1) The line is well-formed: with the attacker's key supplied explicitly it
    %% verifies. A rejection below therefore means "untrusted key", not "bad line".
    #{ok := true, entries := 1, legacy := 0} =
        broker_audit:verify(ForgedPath, [PubB64]),
    %% (2) A trusted key exists on disk (a node key the attacker does not hold).
    %% Give it a fixed name so the case is independent of any leftover `*.key'
    %% files another case may have written under the shared data dir.
    TrustedSeed = <<7:256>>,
    {_TPub, _TPriv} = crypto:generate_key(eddsa, ed25519, TrustedSeed),
    TrustedKey = filename:join(Dir, "trusted_test.key"),
    ok = file:write_file(TrustedKey, [base64:encode(TrustedSeed), $\n]),
    %% (3) Anchored verification trusts only the disk store, so it rejects the
    %% attacker-signed line at seq 1.
    #{ok := false, tampered_at := 1, reason := bad_signature} =
        broker_audit:verify_anchored(ForgedPath),
    %% (4) The decisive hole: with no live key loaded, the bare `verify/0' skips
    %% the signature check entirely and calls the forged trail intact -- the false
    %% "ok" the route must never return. Anchored verification still rejects it.
    without_live_key(fun() ->
        #{ok := true, entries := 1} = broker_audit:verify(ForgedPath),
        #{ok := false, reason := bad_signature} =
            broker_audit:verify_anchored(ForgedPath)
    end),
    %% (5) Materialise the attacker's seed under the trusted data dir: now it is
    %% anchored key material and anchored verification accepts the forged line.
    ExtraKey = filename:join(Dir, "extra.key"),
    ok = file:write_file(ExtraKey, [base64:encode(Seed), $\n]),
    try
        #{ok := true, entries := 1} = broker_audit:verify_anchored(ForgedPath)
    after
        _ = file:delete(ExtraKey)
    end,
    %% (6) The route is wired to the anchored verifier: a forged live trail under
    %% a no-live-key node answers 409 (old `verify/0' would have returned 200).
    ok = file:write_file(audit_path(), [Forged, $\n]),
    without_live_key(fun() ->
        {409, _, BadBody} = broker_admin_http:handle(
                              get, <<"/api/v1/audit/verify">>, #{}, <<>>),
        #{<<"ok">> := false, <<"reason">> := <<"bad_signature">>} =
            json:decode(iolist_to_binary(BadBody))
    end),
    _ = file:delete(audit_path()),
    _ = file:delete(TrustedKey),
    ok.

%%%_* 12. Write-failure contiguity -------------------------------------------

%% A transient write failure must not advance the `{seq, prev}' cursor. If it did,
%% the next line written (once the disk recovers) would carry a `prev' pointing at
%% a hash that never reached disk, and `verify/0' would report `chain_break' for
%% it and every line after it -- a transient ENOSPC/EACCES masquerading as
%% tampering and breaking the trail until a restart. Here the audit path is made
%% a *directory*, so `file:open'/2 answers `{error, eisdir}': the blocked event is
%% dropped (audit is best-effort under a write failure) but the chain stays
%% contiguous, and the recovered event links to the last hash actually persisted.
write_failure_keeps_the_chain_contiguous(Config) ->
    Dir = ?config(dir, Config),
    Good = unique_name(),
    BlockedName = "blocked_" ++ integer_to_list(erlang:unique_integer([positive])),
    Blocked = filename:join(Dir, BlockedName),
    stop_writer(),
    application:set_env(broker_audit, file, Good),
    ok = broker_audit:reset(),
    _ = ensure_writer(),
    %% Two events land on disk with a healthy path: seq 1 and 2.
    emit_n(2),
    %% Point the writer at a directory: every append now fails with eisdir.
    ok = file:make_dir(Blocked),
    application:set_env(broker_audit, file, BlockedName),
    emit_to_buffer(#{type => 'auth.failure', result => error, reason => blocked}),
    ok = broker_audit:flush(),
    %% Recover: appends succeed again.
    application:set_env(broker_audit, file, Good),
    emit_to_buffer(#{type => 'auth.failure', result => error, reason => recovered}),
    ok = broker_audit:flush(),
    try
        %% The two good lines plus the recovered one form a contiguous chain; the
        %% blocked event was dropped, not turned into a permanent break.
        #{ok := true, entries := 3, legacy := 0} = broker_audit:verify(),
        Seqs = [S || #{<<"seq">> := S} <- [decode_line(L) || L <- read_lines()]],
        [1, 2, 3] = Seqs
    after
        _ = file:del_dir(Blocked)
    end,
    ok.

%% Run `Fun' with the module's in-memory key state cleared, simulating "writer
%% never started in this VM", then restore it. `persistent_term' is node-global and
%% survives process death, so this is the only way to reach the no-key path in a
%% suite whose boot already loaded a configured key.
without_live_key(Fun) ->
    Key = {broker_audit, state},
    case persistent_term:get(Key, undefined) of
        undefined ->
            Fun();
        Saved ->
            persistent_term:erase(Key),
            try Fun() after persistent_term:put(Key, Saved) end
    end.


replace_at(List, Idx, New) ->
    {Before, [_Old | After]} = lists:split(Idx - 1, List),
    Before ++ [New | After].

%% Flip the first hex digit of the first "hash":"...." value we can find. If the
%% line has no hash field, flip its first byte after the opening brace instead --
%% either way the line's content changes and its stored hash must stop matching.
flip_one_char(Line) ->
    flip_one_char(Line, byte_size(Line)).

flip_one_char(<<${, Rest/binary>>, _Len) ->
    %% Skip to the first '"', flip the char after it.
    flip_val(Rest).

flip_val(<<$", C, Rest/binary>>) ->
    Flipped = flip_digit(C),
    <<${, $", Flipped, Rest/binary>>;
flip_val(<<B, Rest/binary>>) ->
    <<B, (flip_val(Rest))/binary>>.

flip_digit(C) when C >= $0, C < $9 -> ((C - $0 + 1) rem 10) + $0;
flip_digit(_) -> $0.
