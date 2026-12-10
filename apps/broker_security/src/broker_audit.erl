%% @doc Tamper-evident security-event audit trail (S13).
%%
%% `broker_config_audit' writes one boot-time config snapshot with a per-line
%% SHA-256 that is *not* linked to anything; edit, delete or reorder a line and
%% the digest still matches. This module closes that gap for *security events*:
%% every record is appended to a hash chain (each `hash' covers the previous
%% hash) and signed with Ed25519, so a writer who can rewrite the file but does
%% not hold the private key cannot forge a consistent chain.
%%
%% == Never on the hot path ==
%%
%% Authentication and ACL decisions run on every connection and every message
%% (eight protocol apps call `broker_security:authorize/2'). Audit must never
%% block there. So `emit/1' only appends to a bounded ETS ring buffer in the
%% caller's process -- O(1), no message round-trip, no gen_server call -- and a
%% separate writer process (`broker_audit' gen_server) drains the buffer
%% asynchronously, computes the chain and writes the file. This mirrors
%% `broker_metrics' (writes are `counters:add/3', not calls) and
%% `broker_admission' (the hot path stays local).
%%
%% Two consequences follow, both deliberate:
%%
%%   * **Audit never takes the broker down.** If the writer dies or the disk is
%%     full, the application still boots and traffic still flows; the only
%%     effect is that records are dropped and counted (`dropped/0'). An audit
%%     record is evidence, not a gate -- the same posture `broker_config_audit'
%%     already takes.
%%   * **The buffer is bounded.** When it is full, `emit/1' drops the record and
%%     bumps the drop counter instead of applying back-pressure. A security
%%     event storm (credential stuffing) must not be able to stall the broker by
%%     filling an unbounded queue.
%%
%% == Record shape (one JSON line) ==
%%
%% ```
%% {"seq":N,"at":Ms,"type":"authz.deny","principal":"alice","tenant":"t1",
%%  "action":"publish","destination":"t2/x","result":"deny","reason":"acl",
%%  "prev":"<hex sha256 of previous line's hash>",
%%  "hash":"<hex sha256 of canonical(record-without-hash/sig)>",
%%  "sig":"<hex ed25519 signature over hash>"}
%% '''
%%
%% `prev' links the chain; `hash' covers every field including `prev'; `sig'
%% authenticates `hash' with the node's auditor key. `verify/0,1' walks the file
%% line by line checking both the chain and every signature.
%%
%% == Key handling ==
%%
%% The auditor key is a 32-byte Ed25519 seed, base64, read from
%% `broker_audit.private_key' (env) or the file at `broker_audit.private_key_file'
%% when either is set. When neither is set the key is **persisted** so the trail
%% still verifies across restarts: a fresh seed is generated once and written
%% (base64, mode 0600) to `broker_audit.key_file' under `broker_storage.data_dir'
%% (default `audit.key'); later boots reload it. Set `broker_audit.persist_key =
%% false' to keep the old ephemeral behaviour, or pin the key explicitly with
%% `broker_audit.private_key' (production). If the key file cannot be written the
%% module falls back to an ephemeral key with a warning -- audit must never stop
%% the broker from booting. The public half is exposed as `pubkey/0', served by
%% the admin API at `GET /api/v1/audit/pubkey', so an offline verifier needs only
%% the public key (or, after a rotation, the full retained set at `pubkeys/0' /
%% `GET /api/v1/audit/pubkeys').
%%
%% == Key rotation ==
%%
%% An integrated operator can call `rotate_key/0' (admin
%% `POST /api/v1/audit/rotate') to sign *new* entries with a fresh key while the
%% whole existing chain stays verifiable. The managed key store
%% (`broker_audit.key_file') is a newline-separated list of base64 seeds,
%% oldest-to-newest, the last line the active signing key; rotation appends a
%% seed and switches the active key, and `verify/0,1' then checks each line
%% against every retained key. The on-disk *record* format is unchanged -- a line
%% still carries a single `sig', and verification simply tries the known keys
%% until one matches -- so no verifier needs a per-line key id. Rotation is
%% refused when the key is pinned via `broker_audit.private_key' /
%% `private_key_file' (config owns it) or when persistence is off (nothing
%% durable to rotate). Retained keys are never dropped: discarding one would
%% strand the history it signed.
%%
%% == Boundary: tail truncation ==
%%
%% A hash chain detects edits, deletions and reorders *strictly before* the end
%% of the file, because the next line's `prev' no longer matches. It cannot, by
%% itself, detect truncation of the *trailing* lines: dropping the last N lines
%% leaves a shorter chain that still verifies. Closing that needs an external
%% anchor (ship each tail hash to a separate store, an append-only sink, or a
%% trusted timestamp) -- out of scope for this module, same boundary as the
%% still-open external-KMS item in `docs/security.md' §12. `entries' lets a
%% monitor alert on an unexpected drop, which is the honest mitigation we ship.
-module(broker_audit).

%% Hot-path emit + the query/verify surface.
-export([init/0, reset/0, start_link/0]).
-export([emit/1, verify/0, verify/1, verify/2, pubkey/0, pubkeys/0,
         rotate_key/0, dropped/0, path/0, flush/0]).
%% Anchored verification + the pure signer, used to prove the anchor holds.
-export([verify_anchored/0, verify_anchored/1, anchored_keys/0,
         signed_line/2, data_dir/0]).
%% gen_server callbacks (dispatched only at runtime).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2, code_change/3]).

-define(PT, {?MODULE, state}).
-define(DROP_KEY, {?MODULE, drop_ref}).
-define(TAB, broker_audit_buffer).
-define(BUF_MAX, 10000).
-define(DRAIN_MS, 50).
-define(DEFAULT_FILE, "audit.log").

%%%_* Public API ------------------------------------------------------------

%% @doc Create the ring buffer and drop counter. Called by `broker_security_app'
%% before the supervisor, so a front end that authenticates during boot always
%% finds a buffer to write into (mirrors `broker_admission:init/0' and
%% `broker_revocation:init/0'). Idempotent.
-spec init() -> ok.
init() ->
    case ets:whereis(?TAB) of
        undefined ->
            _ = ets:new(?TAB, [named_table, public, ordered_set,
                               {write_concurrency, true},
                               {read_concurrency, true}]),
            ok;
        _Tid ->
            ok
    end,
    _ = drop_ref(),
    ok.

-doc "Drop the ring buffer contents and reset the drop counter (tests only).".
%% Also tells a live writer to re-read the chain head, so a test that points the
%% module at a fresh file does not inherit a cursor computed from the previous
%% file (which would append seq N+1 to a one-line chain and look like tampering).
-spec reset() -> ok.
reset() ->
    _ = try ets:delete_all_objects(?TAB) catch error:badarg -> ok end,
    _ = try atomics:put(drop_ref(), 1, 0) catch _:_ -> ok end,
    _ = try gen_server:call(?MODULE, reset_chain, 5000) catch _:_ -> ok end,
    ok.

-spec start_link() -> {ok, pid()}.
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% @doc Append one security event. Total and non-blocking: a malformed event, a
%% missing buffer, or a full buffer all return `ok' -- audit must never make an
%% authentication or authorization decision fail. The writer fills in
%% `seq'/`prev'/`hash'/`sig' when it drains.
%%
%% Non-map events are ignored (the caller may pass a richer shape; only maps are
%% recorded, so a bad call is a no-op rather than a crash).
-spec emit(map()) -> ok.
emit(Event) when is_map(Event) ->
    case enabled() of
        false ->
            ok;
        true ->
            try
                case ets:info(?TAB, size) of
                    N when is_integer(N), N >= ?BUF_MAX ->
                        bump_drop();
                    _ ->
                        Key = erlang:unique_integer([monotonic, positive]),
                        _ = ets:insert(?TAB, {Key, Event}),
                        ok
                end
            catch
                error:badarg ->
                    %% Buffer not created (module not started): drop silently,
                    %% same as `broker_admission' tolerating a missing table.
                    ok
            end
    end;
emit(_Other) ->
    ok.

%% @doc Verify the trail at the configured path, checking every signature
%% against every retained key (`pubkeys/0'). Before any rotation there is a
%% single key; after one, older lines verify under an older retained key.
-spec verify() -> map().
verify() ->
    verify(path(), all_pubkeys()).

%% @doc Verify a specific audit file against this node's retained keys.
-spec verify(file:filename_all()) -> map().
verify(Path) ->
    verify(Path, all_pubkeys()).

%% @doc Verify a specific audit file against an explicit base64 public key (a
%% single key) or a list of them (e.g. every key returned by
%% `GET /api/v1/audit/pubkeys` after a rotation). Passing keys is how an offline
%% verifier checks a copied log without trusting -- or even running -- the node
%% that wrote it; a line's signature is accepted if it verifies under any of the
%% supplied keys. Returns `#{ok => true, entries => N, legacy => L}` or
%% `#{ok => false, tampered_at => Seq, reason => Reason}`.
%% `legacy` counts pre-chain lines (present before this module existed) that are
%% skipped rather than failed.
-spec verify(file:filename_all(), binary() | [binary()] | undefined) -> map().
verify(Path, PubOrPubs) ->
    Pubs = normalize_pubs(PubOrPubs),
    case file:read_file(Path) of
        {error, enoent} ->
            #{ok => true, entries => 0, legacy => 0};
        {error, Reason} ->
            #{ok => false, reason => Reason};
        {ok, Bin} ->
            Lines = [L || L <- binary:split(Bin, <<"\n">>, [global]), L =/= <<>>],
            try
                verify_lines(Lines, undefined, Pubs, 0, 0)
            catch
                throw:{tampered, Seq, Reason} ->
                    #{ok => false, tampered_at => Seq, reason => Reason}
            end
    end.

%% `undefined` preserves the "no key, skip the signature check" path (module not
%% started); a lone binary is a one-key list; a list is used as-is.
normalize_pubs(undefined) -> undefined;
normalize_pubs(Pub) when is_binary(Pub) -> [Pub];
normalize_pubs(Pubs) when is_list(Pubs) -> Pubs.

%% @doc The storage data directory. The single trusted root for verification:
%% whoever can write `<data_dir>/*.key' also owns the live process and can sign
%% anything, so a key materialised there is trusted by construction.
-spec data_dir() -> file:filename_all().
data_dir() ->
    application:get_env(broker_storage, data_dir, "data").

%% @doc The trusted key set for verifying *this* node's live trail file: the live
%% retained keys plus every `*.key' seed file found under the data directory, so
%% a key materialised to disk but not loaded (a key from a prior boot, or the
%% current one after a `reset/0' test hook) is still honoured. This closes the
%% swap the other way around -- a forged trail signed by a key the node never had
%% cannot verify, because that key is not here. Returns `[Key | Live]'; `[]' only
%% when neither disk nor live keys exist (the anchored verifier then reports
%% nothing-verified rather than accepting).
-spec anchored_keys() -> [binary()].
anchored_keys() ->
    case on_disk_keys() of
        [] -> pubkeys();
        OnDisk -> OnDisk ++ pubkeys()
    end.

%% The public key (base64, what `verify/2' checks against) for every decodable
%% seed across each `<data_dir>/*.key' file. Seeds are converted the same way
%% `keys_from_seeds/2' does at boot, so a key materialised on disk -- even one the
%% live process never loaded -- is trusted and its signed lines verify. Oldest
%% line first; absent/unreadable files contribute nothing.
on_disk_keys() ->
    Dir = data_dir(),
    Seeds = lists:flatmap(
              fun(File) -> read_seed_list(filename:join(Dir, File)) end,
              key_files(Dir)),
    [base64:encode(Pub) || Seed <- Seeds,
                           {Pub, _Priv} <-
                               [crypto:generate_key(eddsa, ed25519, Seed)]].

%% `data_dir/0' is an env string in practice, so `file:list_dir/1' hands back
%% string names; but the same code must work when the dir is a binary, so accept
%% either extension shape. (Comparing only to a binary here silently matched
%% nothing and made anchored verification ignore the on-disk store entirely.)
key_files(Dir) ->
    case file:list_dir(Dir) of
        {ok, Names} -> lists:sort([N || N <- Names, is_key_file(N)]);
        {error, _} -> []
    end.

is_key_file(Name) ->
    filename:extension(Name) =:= ".key" orelse
        filename:extension(Name) =:= <<".key">>.

%% @doc Verify this node's live trail file against the *anchored* (trusted) key
%% set -- the authoritative in-band integrity verdict. Use this, not `verify/0',
%% as the node's own integrity check: it will not accept a trail signed only by
%% a key the node never held (see `anchored_keys/0').
-spec verify_anchored() -> map().
verify_anchored() ->
    verify_anchored(path()).

%% @doc Verify a specific audit file against the anchored (trusted) key set. The
%% file need not be this node's own trail -- an operator verifying a backup copy
%% still checks signatures against keys trusted for *this* node's data directory,
%% not against a key embedded in the copy itself.
-spec verify_anchored(file:filename_all()) -> map().
verify_anchored(Path) ->
    case anchored_keys() of
        [] ->
            %% No trusted key at all (module not started / nothing on disk): report
            %% it rather than silently accepting a signature-less "ok".
            #{ok => false, reason => no_trusted_key};
        Keys ->
            verify(Path, Keys)
    end.

%% @doc Build one signed JSON audit line from a map of fields (the caller supplies
%% `seq'/`prev' plus the record fields; `hash'/`sig' are computed here) signed
%% with the given raw 32-byte private key. A pure helper for an offline signer or
%% a test that forges a trail line to prove the anchored verifier rejects a key
%% it does not trust.
-spec signed_line(map(), binary()) -> binary().
signed_line(Fields, Priv) when is_binary(Priv) ->
    Hash = record_hash(Fields),
    Sig = bin_to_hex(crypto:sign(eddsa, none, hex_to_bin(Hash), [Priv, ed25519])),
    iolist_to_binary(json:encode(wire(Fields#{hash => Hash, sig => Sig}))).

%% Every retained public key, or `pubkey()` (which may be `undefined`) when the
%% module carries no key set at all.
all_pubkeys() ->
    case pubkeys() of
        [] -> pubkey();
        Pubs -> Pubs
    end.

%% @doc The node's auditor public key, base64. `undefined` if the module has no
%% key (not started). This is the *active* signing key; after a rotation, older
%% lines are still verifiable and their keys are at `pubkeys/0`.
-spec pubkey() -> binary() | undefined.
pubkey() ->
    case persistent_term:get(?PT, undefined) of
        #{pubkey := Pub} -> Pub;
        _ -> undefined
    end.

%% @doc Every retained auditor public key, base64, oldest-to-newest (the last is
%% the active one). An offline verifier that copies a trail spanning a rotation
%% needs all of them; `[pubkey()]` before any rotation, `[]` if not started.
-spec pubkeys() -> [binary()].
pubkeys() ->
    case persistent_term:get(?PT, undefined) of
        #{pubkeys := Pubs} -> Pubs;
        #{pubkey := Pub} -> [Pub];
        _ -> []
    end.

%% @doc Rotate the auditor key: sign new entries with a fresh key while keeping
%% every existing line verifiable under the retained keys. Only available when
%% the key is in the managed store (persisted), not when it is pinned by config
%% or when persistence is off. Flushes buffered events under the current key
%% before switching, so the rotation boundary is exact. Returns the new active
%% public key (base64) or `{error, Reason}`.
-spec rotate_key() -> {ok, binary()} | {error, term()}.
rotate_key() ->
    try gen_server:call(?MODULE, rotate_key, 15000)
    catch exit:{noproc, _} -> {error, not_running};
          exit:{normal, _} -> {error, not_running}
    end.

%% @doc How many events were dropped because the buffer was full (since boot).
-spec dropped() -> non_neg_integer().
dropped() ->
    try atomics:get(drop_ref(), 1)
    catch _:_ -> 0 end.

%% @doc The audit file path.
-spec path() -> file:filename_all().
path() ->
    filename:join(data_dir(), application:get_env(broker_audit, file, ?DEFAULT_FILE)).

%% @doc Synchronously drain the buffer to disk and return. The periodic writer
%% already drains every ?DRAIN_MS; this is the explicit handle for a graceful
%% shutdown, an operator action, or a test that must not poll for the tick. It is
%% a `gen_server:call', so it also waits for the writer to be alive -- if it is
%% not (crashed, never started) the call exits, which is the one condition under
%% which flushing is impossible. Returns `ok' whether or not there was anything
%% to write.
-spec flush() -> ok.
flush() ->
    gen_server:call(?MODULE, flush, 15000).

%%%_* gen_server ------------------------------------------------------------

init([]) ->
    {Priv, Pub, Pubs, Source} = load_key(),
    persistent_term:put(?PT, #{priv => Priv, pubkey => base64:encode(Pub),
                               pubkeys => Pubs, source => Source}),
    {Seq, Prev} = chain_state(),
    _ = erlang:send_after(?DRAIN_MS, self(), drain),
    {ok, #{seq => Seq, prev => Prev}}.

handle_call(flush, _From, St) ->
    {Reply, St1} = drain_once(St),
    {reply, Reply, St1};
handle_call(rotate_key, _From, St) ->
    {Reply, St1} = do_rotate_key(St),
    {reply, Reply, St1};
handle_call(reset_chain, _From, _St) ->
    %% Test hook: drop any in-memory cursor and re-read it from the configured
    %% file, so a fresh per-testcase file starts the chain at seq 1.
    {Seq, Prev} = chain_state(),
    {reply, ok, #{seq => Seq, prev => Prev}};
handle_call(_Req, _From, St) ->
    {reply, {error, unsupported}, St}.

handle_cast(_Msg, St) ->
    {noreply, St}.

handle_info(drain, St) ->
    {_Reply, St1} = drain_once(St),
    _ = erlang:send_after(?DRAIN_MS, self(), drain),
    {noreply, St1};
handle_info(_Other, St) ->
    {noreply, St}.

terminate(_Reason, St) ->
    %% Best effort: flush what is buffered so a clean shutdown does not lose
    %% events silently.
    {_Reply, _St1} = drain_once(St),
    ok.

code_change(_OldVsn, St, _Extra) ->
    {ok, St}.

%%%_* Draining --------------------------------------------------------------

%% Take everything currently buffered, sort by insertion key (the unique_integer
%% gives a total order matching emit order), and append each to the chain. The
%% {seq, prev} cursor lives in the gen_server state and is threaded forward, so a
%% drain never re-reads the whole file -- only the writer touches the chain head.
drain_once(St) ->
    case enabled() of
        false -> {ok, St};
        true ->
            Rows = try ets:tab2list(?TAB) catch error:badarg -> [] end,
            case Rows of
                [] -> {ok, St};
                _ ->
                    %% Remove exactly the rows we snapshotted, by key. A blanket
                    %% `ets:delete_all_objects/1' would also wipe any event a
                    %% concurrent `emit/1' inserts between the `tab2list' above
                    %% and this call -- silently losing a security event (and
                    %% without bumping `dropped/0'). Keys are unique, so per-key
                    %% deletion is exact and the racer survives to the next drain.
                    _ = try [ets:delete(?TAB, Key) || {Key, _} <- Rows]
                        catch error:badarg -> ok end,
                    Sorted = lists:keysort(1, Rows),
                    Seq = maps:get(seq, St),
                    Prev = maps:get(prev, St),
                    {LastSeq, LastHash, WriteResult} = append_all(Sorted, Seq, Prev),
                    log_write_error(WriteResult, maps:get(write_error, St, ok)),
                    {ok, St#{seq => LastSeq, prev => LastHash,
                             write_error => WriteResult}}
            end
    end.

%% Fold the buffered events into the file, threading {seq, prev} forward and
%% returning the cursor after the last line *actually written*, plus the write
%% result. An append failure stops the fold and leaves the cursor at the last hash
%% on disk (see the error clause) -- the un-written events are dropped.
append_all([], Seq, Prev) ->
    {Seq, Prev, ok};
append_all([{_Key, Event} | Rest], Seq, Prev) ->
    Signed = sign_record(Event, Seq, Prev),
    case append_line(Signed) of
        ok ->
            append_all(Rest, Seq + 1, maps:get(hash, Signed));
        {error, Reason} ->
            %% A failed append must NOT advance the {seq, prev} cursor. If it did,
            %% the next line written (once the disk recovers) would carry a `prev'
            %% pointing at a hash that never reached disk, and `verify' would report
            %% `chain_break' for it and every line after it -- a transient
            %% ENOSPC/EACCES would masquerade as tampering and break the trail until
            %% a restart. Stopping here keeps the chain contiguous: the next event
            %% reuses this seq and links to the last hash actually persisted. This
            %% batch's remaining events are dropped (audit is best-effort under a
            %% write failure); the caller surfaces it once, not per 50ms drain.
            {Seq, Prev, {error, Reason}}
    end.

%% Surface a write failure once, on the ok->{error, _} transition, so a full disk
%% does not log a warning on every drain. A later success clears it silently.
log_write_error(ok, _Was) ->
    ok;
log_write_error({error, _Reason}, {error, _Previous}) ->
    ok;                                   %% already reported; stay quiet until it recovers
log_write_error({error, Reason}, _Was) ->
    logger:warning("broker_audit: append failed (~p); dropping the un-written events "
                   "but keeping the chain contiguous. Further failures are "
                   "suppressed until a write succeeds.", [Reason]),
    ok.

%% Fill in seq/at/defaults, then hash the canonical record and sign the hash.
sign_record(Event, Seq, Prev) ->
    At = maps:get(at, Event, erlang:system_time(millisecond)),
    Base = Event#{seq => Seq, at => At, prev => Prev},
    Hash = record_hash(Base),
    Sig = sign(Hash),
    Base#{hash => Hash, sig => Sig}.

%% `hash' = sha256 over a deterministic encoding of every field except `hash'
%% and `sig'. We normalise to a binary-keyed wire map with only JSON-safe values,
%% then `term_to_binary' it: two records that differ only in map iteration order
%% hash identically, and the same record always hashes the same across runs and
%% nodes. Crucially this uses the *same* `wire/1' the encoder uses, so the value
%% a verifier recovers by decoding the JSON line recomputes to the same hash.
record_hash(Base) ->
    Wire = wire(maps:without([hash, sig], Base)),
    binary:encode_hex(crypto:hash(sha256, term_to_binary(Wire, [{minor_version, 2}])),
                      lowercase).

append_line(Record) ->
    Path = path(),
    try
        _ = filelib:ensure_dir(Path),
        Line = [iolist_to_binary(json:encode(wire(Record))), $\n],
        case file:open(Path, [append, raw, binary]) of
            {ok, Fd} ->
                Result = file:write(Fd, Line),
                _ = file:close(Fd),
                Result;
            {error, _} = Err ->
                Err
        end
    catch
        _:_ -> {error, audit_write_failed}
    end.

%%%_* Chain state -----------------------------------------------------------

%% The next {seq, prev}: read the tail of the file so a restart continues the
%% chain instead of starting a fresh, unlinked one. If the file is absent or its
%% last line is unparseable we start at seq 1 with prev "genesis"; that is a
%% visible boundary, not a silent reset.
chain_state() ->
    case file:read_file(path()) of
        {ok, Bin} ->
            Lines = [L || L <- binary:split(Bin, <<"\n">>, [global]), L =/= <<>>],
            case last_chain_line(lists:reverse(Lines)) of
                {Seq, Hash} -> {Seq + 1, Hash};
                none -> {1, <<"genesis">>}
            end;
        {error, _} ->
            {1, <<"genesis">>}
    end.

%% Find the most recent line that carries seq+hash (skipping any legacy
%% config-audit-style lines that never had them). We reverse so "most recent"
%% means the last line in the file, not the first -- a restart must resume from
%% the tail, otherwise a second run would restart the chain at seq 1 with
%% `prev = genesis' and the file would verify as broken.
last_chain_line([]) ->
    none;
last_chain_line([Line | Rest]) ->
    try json:decode(Line) of
        #{<<"seq">> := Seq, <<"hash">> := Hash}
          when is_integer(Seq), is_binary(Hash) ->
            {Seq, Hash};
        _ ->
            last_chain_line(Rest)
    catch
        _:_ -> last_chain_line(Rest)
    end.

%%%_* Verification ----------------------------------------------------------

verify_lines([], _Prev, _Pubs, Entries, Legacy) ->
    #{ok => true, entries => Entries, legacy => Legacy};
verify_lines([Line | Rest], Prev, Pubs, Entries, Legacy) ->
    try json:decode(Line) of
        #{<<"seq">> := Seq, <<"hash">> := Hash, <<"sig">> := Sig} = Decoded
          when is_integer(Seq), is_binary(Hash), is_binary(Sig) ->
            ExpectedPrev = maps:get(<<"prev">>, Decoded, <<"genesis">>),
            case Prev of
                undefined -> ok;              %% first chain line: prev is anchor
                _ when ExpectedPrev =:= Prev -> ok;
                _ -> throw({tampered, Seq, chain_break})
            end,
            ReHash = recompute_hash(Decoded),
            case ReHash =:= Hash of
                false -> throw({tampered, Seq, hash_mismatch});
                true -> ok
            end,
            case Pubs =:= undefined orelse verify_sig_any(Hash, Sig, Pubs) of
                false -> throw({tampered, Seq, bad_signature});
                true -> ok
            end,
            verify_lines(Rest, Hash, Pubs, Entries + 1, Legacy);
        _ ->
            %% A line without seq/hash/sig is a legacy (pre-chain) record: skip
            %% it and count it, do not fail -- the operator may have upgraded a
            %% node whose audit log predates this module.
            verify_lines(Rest, Prev, Pubs, Entries, Legacy + 1)
    catch
        throw:{tampered, _, _} = T -> throw(T);
        _:_ -> verify_lines(Rest, Prev, Pubs, Entries, Legacy + 1)
    end.

%% Recompute a line's hash from its decoded fields (drop hash/sig), exactly as
%% the writer computed it. The decoded map already has binary keys and JSON
%% scalars, so `wire/1' is idempotent on it.
recompute_hash(Decoded) ->
    WithoutSecrets = maps:without([<<"hash">>, <<"sig">>], Decoded),
    Wire = wire(WithoutSecrets),
    binary:encode_hex(crypto:hash(sha256, term_to_binary(Wire, [{minor_version, 2}])),
                      lowercase).

%%%_* Keys / crypto ---------------------------------------------------------

load_key() ->
    case configured_seed() of
        {ok, Seed} ->
            {Pub, Priv} = crypto:generate_key(eddsa, ed25519, Seed),
            {Priv, Pub, [base64:encode(Pub)], configured};
        undefined ->
            load_or_create_persisted_key()
    end.

%% With no explicit key, persist a generated one so a restart reuses it and the
%% trail still verifies. This closes the old defect where an ephemeral key made
%% every restarted chain unverifiable. Every failure degrades to an ephemeral key
%% rather than failing boot (audit must never take the broker down), but
%% persistence is the default. After a rotation the store holds several seeds;
%% the last is the active signing key and all are retained for verification.
load_or_create_persisted_key() ->
    case persist_key_enabled() of
        true ->
            KeyFile = key_path(),
            case read_seed_list(KeyFile) of
                [] -> generate_and_persist_key(KeyFile);
                Seeds -> keys_from_seeds(Seeds, persisted)
            end;
        false ->
            ephemeral_key("key persistence is disabled")
    end.

%% Reconstruct the active key (the last seed) plus every retained public key.
keys_from_seeds(Seeds, Source) ->
    Pairs = [{Seed, crypto:generate_key(eddsa, ed25519, Seed)} || Seed <- Seeds],
    Pubs = [base64:encode(Pub) || {_Seed, {Pub, _Priv}} <- Pairs],
    {_LastSeed, {Pub, Priv}} = lists:last(Pairs),
    {Priv, Pub, Pubs, Source}.

generate_and_persist_key(KeyFile) ->
    {Pub, Priv} = crypto:generate_key(eddsa, ed25519),
    case write_seed_file(KeyFile, Priv) of
        ok ->
            logger:notice("broker_audit: generated and persisted an Ed25519 key "
                          "at ~ts; the trail verifies across restarts. Pin "
                          "broker_audit.private_key to control the key.", [KeyFile]),
            {Priv, Pub, [base64:encode(Pub)], persisted};
        {error, Reason} ->
            logger:warning("broker_audit: could not persist the generated key at "
                           "~ts (~p); using an ephemeral key, the trail will not "
                           "verify across restarts.", [KeyFile, Reason]),
            {Priv, Pub, [base64:encode(Pub)], ephemeral}
    end.

ephemeral_key(Why) ->
    {Pub, Priv} = crypto:generate_key(eddsa, ed25519),
    logger:warning("broker_audit: ~ts; generated an ephemeral Ed25519 key, the "
                   "trail will not verify across restarts.", [Why]),
    {Priv, Pub, [base64:encode(Pub)], ephemeral}.

persist_key_enabled() ->
    application:get_env(broker_audit, persist_key, true) =:= true.

key_path() ->
    DataDir = application:get_env(broker_storage, data_dir, "data"),
    filename:join(DataDir, application:get_env(broker_audit, key_file, "audit.key")).

%% Rotate the active key: append a fresh seed to the managed store, then flip the
%% in-memory active key. Only a `persisted' store is rotatable -- a configured key
%% is owned by config, and an ephemeral one has nowhere durable to record a new
%% key. A write failure aborts the rotation (the active key is unchanged), so we
%% never sign with a key we could not persist.
do_rotate_key(St) ->
    case persistent_term:get(?PT, undefined) of
        #{source := persisted} = Old ->
            %% Flush buffered events under the current key first, so the rotation
            %% boundary is exact: everything before it is signed by the old key.
            {_Reply, St1} = drain_once(St),
            KeyFile = key_path(),
            {NewPub, NewPriv} = crypto:generate_key(eddsa, ed25519),
            case append_seed_file(KeyFile, NewPriv) of
                ok ->
                    Pubs = maps:get(pubkeys, Old, [maps:get(pubkey, Old)]),
                    NewPubB = base64:encode(NewPub),
                    persistent_term:put(?PT, Old#{priv => NewPriv,
                                                  pubkey => NewPubB,
                                                  pubkeys => Pubs ++ [NewPubB]}),
                    logger:notice("broker_audit: rotated the auditor key; new "
                                  "entries are signed with ~ts, history stays "
                                  "verifiable under the retained keys.", [NewPubB]),
                    {{ok, NewPubB}, St1};
                {error, Reason} ->
                    logger:warning("broker_audit: key rotation failed to persist at "
                                   "~ts (~p); active key unchanged.", [KeyFile, Reason]),
                    {{error, {persist_failed, Reason}}, St1}
            end;
        #{source := Source} ->
            {{error, {not_rotatable, Source}}, St};
        _ ->
            {{error, not_running}, St}
    end.

%% Read every valid 32-byte seed from the managed store (one base64 per line,
%% oldest-to-newest). Blank or undecodable lines are skipped; an absent file or
%% one with no valid seed yields `[]`, which the caller treats as "create".
read_seed_list(File) ->
    case file:read_file(File) of
        {ok, Bin} ->
            Lines = [L || L <- binary:split(Bin, <<"\n">>, [global]), L =/= <<>>],
            lists:filtermap(
              fun(Line) ->
                  case decode_seed(string:trim(Line)) of
                      {ok, Seed} -> {true, Seed};
                      undefined -> false
                  end
              end, Lines);
        {error, _} ->
            []
    end.

%% Persist a single seed, overwriting the file (first-boot creation). Owner-only
%% permissions; a write failure is returned so the caller can fall back to an
%% ephemeral key instead of failing boot.
write_seed_file(File, Seed) ->
    try
        _ = filelib:ensure_dir(File),
        case file:write_file(File, <<(base64:encode(Seed))/binary, $\n>>) of
            ok ->
                _ = file:change_mode(File, 8#600),
                ok;
            {error, Reason} ->
                {error, Reason}
        end
    catch
        _:_ -> {error, write_failed}
    end.

%% Append a seed line (rotation), preserving the retained keys. A prior line may
%% lack a trailing newline (edited by hand, written by a tool, or left partial by
%% a crash); re-establish the boundary first so the new seed is not fused onto
%% the old one (`seedA' + `seedB' would become one undecodable line, silently
%% dropping both keys on the next boot). Best-effort chmod; a write failure is
%% returned so rotation can abort instead of switching to a key it could not
%% persist.
append_seed_file(File, Seed) ->
    try
        _ = filelib:ensure_dir(File),
        Sep = separator(File),
        case file:open(File, [append, raw, binary]) of
            {ok, Fd} ->
                Result = file:write(Fd, <<Sep/binary, (base64:encode(Seed))/binary, $\n>>),
                _ = file:close(Fd),
                _ = file:change_mode(File, 8#600),
                Result;
            {error, Reason} ->
                {error, Reason}
        end
    catch
        _:_ -> {error, write_failed}
    end.

%% `<<>>' when the store is absent/empty or already newline-terminated (the
%% normal case), else `<<"\n">>' so the appended seed starts its own line.
separator(File) ->
    case file:read_file(File) of
        {ok, Bin} when byte_size(Bin) > 0 ->
            case binary:last(Bin) of
                $\n -> <<>>;
                _ -> <<"\n">>
            end;
        _ ->
            <<>>
    end.

configured_seed() ->
    case application:get_env(broker_audit, private_key) of
        {ok, B64} when is_binary(B64) -> decode_seed(B64);
        {ok, B64} when is_list(B64) -> decode_seed(iolist_to_binary(B64));
        {ok, _} -> undefined;
        undefined ->
            case application:get_env(broker_audit, private_key_file) of
                {ok, File} -> read_seed_file(File);
                undefined -> undefined
            end
    end.

decode_seed(B64) ->
    try
        Seed = base64:decode(B64),
        case byte_size(Seed) of
            32 -> {ok, Seed};
            _ -> undefined
        end
    catch _:_ -> undefined end.

read_seed_file(File) ->
    case file:read_file(File) of
        {ok, Bin} ->
            case decode_seed(string:trim(Bin)) of
                {ok, Seed} -> {ok, Seed};
                undefined -> undefined
            end;
        {error, _} ->
            undefined
    end.

sign(Hash) ->
    case persistent_term:get(?PT, undefined) of
        #{priv := Priv} ->
            bin_to_hex(crypto:sign(eddsa, none, hex_to_bin(Hash), [Priv, ed25519]));
        _ ->
            <<>>
    end.

verify_sig(Hash, SigHex, PubB64) ->
    try
        Pub = base64:decode(PubB64),
        crypto:verify(eddsa, none, hex_to_bin(Hash), hex_to_bin(SigHex), [Pub, ed25519])
    catch _:_ ->
        false
    end.

%% A line verifies if its signature matches *any* retained key -- so a trail that
%% spans a rotation is still accepted. An empty key list can verify nothing.
verify_sig_any(_Hash, _SigHex, []) ->
    false;
verify_sig_any(Hash, SigHex, Pubs) ->
    lists:any(fun(Pub) -> verify_sig(Hash, SigHex, Pub) end, Pubs).

bin_to_hex(Bin) -> binary:encode_hex(Bin, lowercase).
hex_to_bin(Hex) -> binary:decode_hex(Hex).

%%%_* Canonical wire form ----------------------------------------------------

%% The single normaliser used for BOTH the hash and the on-disk encoding, so
%% the verifier -- which recovers a record by decoding the JSON line -- recomputes
%% exactly the hash the writer computed. It maps every record to a binary-keyed
%% map whose values are only JSON-native scalars (binary/number/boolean/null)
%% and lists/maps thereof, and it is idempotent on `json:decode' output.
%%
%% The one subtlety: atoms must become binaries *before* encoding, because
%% `json:encode' renders an atom as a string that decodes back to a binary. If
%% we hashed an atom value but wrote its decoded binary form, the two sides
%% would diverge. So `wire(undefined) =:= <<"undefined">>' and, symmetrically,
%% the verifier's `wire(<<"undefined">>) =:= <<"undefined">>'. Same for keys.
wire(Term) when is_map(Term) ->
    maps:from_list([{wire_key(K), wire(V)} || {K, V} <- maps:to_list(Term),
                                              json_safe(V)]);
wire(Term) when is_list(Term) ->
    [wire(V) || V <- Term];
wire(Term) when is_atom(Term) ->
    atom_to_binary(Term, utf8);
wire(Term) when is_binary(Term) ->
    Term;
wire(Term) when is_number(Term) ->
    Term;
wire(_) ->
    null.

wire_key(K) when is_atom(K) -> atom_to_binary(K, utf8);
wire_key(K) when is_binary(K) -> K;
wire_key(K) when is_integer(K) -> integer_to_binary(K);
wire_key(K) -> iolist_to_binary(io_lib:format("~p", [K])).

json_safe(V) ->
    not (is_pid(V) orelse is_reference(V) orelse is_function(V) orelse is_port(V)).

%%%_* Small helpers ---------------------------------------------------------

enabled() ->
    application:get_env(broker_audit, enabled, true) =:= true.

drop_ref() ->
    case persistent_term:get(?DROP_KEY, undefined) of
        undefined ->
            Ref = atomics:new(1, [{signed, false}]),
            persistent_term:put(?DROP_KEY, Ref),
            Ref;
        Ref ->
            Ref
    end.

bump_drop() ->
    try atomics:add(drop_ref(), 1, 1) catch _:_ -> ok end.
