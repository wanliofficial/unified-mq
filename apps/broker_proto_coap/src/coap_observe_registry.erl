%% @doc Durable CoAP Observe registry — PURE core (no process, no IO).
%%
%% The observation map is `#{Key => Record}' where
%%   Key    = {key_kind :: principal | endpoint, Id :: term()}
%%            principal -> Id is the broker_security principal (DTLS/OSCORE),
%%            endpoint  -> Id is {IP, Port, Token} (plain UDP).
%%   Record = #{dest, tenant, max_age, checkpointed_seq, last_notified}.
%%
%% The store (coap_observe_store) owns durability + ra (Phase 2); this module
%% only folds ops over the map and answers lookups, so the whole policy is
%% unit-testable without a datagram or a cluster.
-module(coap_observe_registry).

-export([register/4, checkpoint/4, apply/2, lookup/2, all/1]).

-type key_kind() :: principal | endpoint.
-type key() :: {key_kind(), term()}.
-type observe_record() :: #{dest := binary(), tenant := binary(),
                            max_age := non_neg_integer(),
                            checkpointed_seq := non_neg_integer(),
                            last_notified := integer()}.
-export_type([key/0, key_kind/0, observe_record/0]).

%% Build a fresh record. `Seq' is the starting Observe sequence (0 at register,
%% RFC 7641 §3.3). `NowMs' is the caller's clock reading -- passed in because
%% `erlang:monotonic_time(millisecond)' is negative on this VM, so a 0 sentinel
%% would make a never-notified relationship immortal (see coap_observe:register/5).
%% `Meta' MUST carry `dest', `tenant', `max_age'.
-spec register(key(), map(), non_neg_integer(), integer()) -> observe_record().
register({_Kind, _Id}, Meta, Seq, NowMs) when is_map(Meta) ->
    #{dest => maps:get(dest, Meta),
      tenant => maps:get(tenant, Meta),
      max_age => maps:get(max_age, Meta),
      checkpointed_seq => Seq,
      last_notified => NowMs}.

%% Advance the durable seq watermark + stamp the notify time. Called amortised
%% by the active notifier (every N advances / T ms). The watermark is monotonic
%% within one notifier's lifetime: a lower Seq is a stale/duplicate checkpoint
%% (or a 2^24 wraparound that cannot occur between amortised checkpoints), so we
%% ignore it rather than crash the notifier. `_Key' is carried for API symmetry /
%% future logging only.
-spec checkpoint(key(), non_neg_integer(), observe_record(), integer()) -> observe_record().
checkpoint(_Key, Seq, Record, NowMs) when Seq >= map_get(checkpointed_seq, Record) ->
    Record#{checkpointed_seq => Seq, last_notified => NowMs};
checkpoint(_Key, _Seq, Record, _NowMs) ->
    Record.

%% Fold one op over the map. register = upsert (idempotent on Key),
%% deregister = remove.
-spec apply(map(), {register, key(), observe_record()} | {deregister, key()}) -> map().
apply(Map, {register, Key, Record}) -> Map#{Key => Record};
apply(Map, {deregister, Key}) -> maps:remove(Key, Map).

-spec lookup(map(), key()) -> {ok, observe_record()} | error.
lookup(Map, Key) -> maps:find(Key, Map).

-spec all(map()) -> [{key(), observe_record()}].
all(Map) -> maps:to_list(Map).
