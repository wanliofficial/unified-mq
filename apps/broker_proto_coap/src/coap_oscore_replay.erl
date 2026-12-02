%% @doc The receive-side replay window of one OSCORE context: pure algebra.
%% No process, no IO, no clock. `coap_oscore_store' owns lifetimes and the disk.
%%
%% RFC 8613 7.4 asks a recipient to reject a message it has already accepted, and
%% 7.2 asks that "read and increment" be atomic. Both are properties of *one*
%% sequence number, so they live here; the store guarantees that only one
%% caller at a time is inside `accept/2'.
%%
%% The window is `high' (the highest Partial IV accepted) plus a bitmap over the
%% `W' slots below it, which is the same shape RFC 8613 Appendix B.1.2 uses for
%% the Echo option and the same shape the rest of this codebase uses for replay
%% defence (MQTT-SN FCnt, CoAP CON dedup). `W' defaults to 32 and is capped at
%% 63 because the bitmap is a machine integer: a wider window would need a
%% bignum bitmap for a threat model nobody has -- an attacker who can send 2^32
%% replayed datagrams has already won by other means.
%%
%% Only the *receive* side exists here. The server never generates a Partial IV
%% (ADR-037 D3), so there is no send-side counter to keep in sync, and the
%% nonce-uniqueness argument reduces to "a given (kid, PIV) is accepted at most
%% once" -- exactly what `accept/2' enforces.
-module(coap_oscore_replay).

-export([new/1, accept/2, high/1, bits/1, window_size/1, advances/1,
         reset_advances/1,
         piv_value/1,
         export/1, import/2]).

%% The Partial IV is a variable-length counter that reaches 2^40 before it
%% grows a fifth byte... it never does: 5 bytes is the maximum the wire allows.
-define(MAX_PIV_BYTES, 5).
-define(MAX_PIV, 1099511627775).      %% 2^40 - 1
-define(BITS, 64).                    %% bitmap width: one machine integer
-define(VSN, 1).

-type state() :: #{window := 1..63, high := integer(),
                   bits := non_neg_integer(), advances := non_neg_integer()}.
-export_type([state/0]).

-spec new(1..63) -> state().
new(Window) when is_integer(Window), Window >= 1, Window =< ?BITS - 1 ->
    #{window => Window, high => -1, bits => 0, advances => 0}.

%% @doc The wire form of a Partial IV: minimal big-endian, no leading zero
%% bytes. RFC 8613 5 strips them (and encodes the value zero as a single 0x00),
%% so the canonical form is the only one an attacker could otherwise replay in
%% two shapes.
-spec piv_value(binary()) -> {ok, non_neg_integer()} | error.
piv_value(<<>>) ->
    error;
piv_value(Bin) when byte_size(Bin) =< ?MAX_PIV_BYTES ->
    Value = binary:decode_unsigned(Bin),
    case Value =< ?MAX_PIV of
        true -> {ok, Value};
        false -> error
    end;
piv_value(_) ->
    error.

%% @doc Accept `Piv' or report it as a replay. The state is returned unchanged
%% on rejection, so a rejected caller learns nothing about the window by
%% observing what a later accept does.
-spec accept(non_neg_integer(), state()) ->
          {ok, state()} | {replay, state()}.
accept(Piv, #{high := High, bits := Bits, window := W, advances := N} = State)
  when Piv >= 0 ->
    if
        High < 0 ->
            {ok, State#{high => Piv, bits => 1, advances => N + 1}};
        Piv > High ->
            %% Shift the bitmap, do not clear it: PIVs strictly between the old
            %% high and the new one were never seen (zero bits), but everything
            %% still inside the window below the old high *was* seen and must
            %% stay rejected. Replacing the bitmap with a single bit would forget
            %% the whole window and make every previously accepted request
            %% replayable again -- which is exactly the hole an OSCORE replay
            %% window exists to close.
            Delta = Piv - High,
            Bits1 = case Delta >= W of
                        true ->
                            %% The old high itself is now out of range, so is
                            %% everything below it: nothing to carry over.
                            1;
                        false ->
                            ((Bits bsl Delta) bor 1) band ((1 bsl W) - 1)
                    end,
            {ok, State#{high => Piv, bits => Bits1, advances => N + 1}};
        true ->
            Distance = High - Piv,
            if
                Distance >= W ->
                    {replay, State};
                Bits band (1 bsl Distance) =/= 0 ->
                    {replay, State};
                true ->
                    {ok, State#{bits => Bits bor (1 bsl Distance),
                                advances => N + 1}}
            end
    end;
accept(_Piv, _State) ->
    {replay, #{}}.

high(#{high := High}) -> High.
bits(#{bits := Bits}) -> Bits.
window_size(#{window := W}) -> W.
advances(#{advances := N}) -> N.

%% @doc Reset the "advances since the last durable write" counter. The store
%% calls this after a successful write: the window on disk now covers exactly
%% these accepts, so the next flush is due after another `flush_advances', not
%% on the very next one. Without it the counter is cumulative and every request
%% after the first flush fsyncs -- measured at ~300 req/s instead of ~2000 in
%% `docs/benchmarks/2026-12-02-s11e-oscore-capacity.md'.
-spec reset_advances(state()) -> state().
reset_advances(State) -> State#{advances => 0}.

%%%_* Persistence -----------------------------------------------------------

%% @doc The on-disk form: `{oscore_window, Vsn, High, Bits}'. The window size is
%% deliberately *not* stored -- it comes from the context configuration, so
%% shrinking a window cannot resurrect an old file that no longer fits it
%% (checked in `import/2').
-spec export(state()) -> binary().
export(#{high := High, bits := Bits}) ->
    term_to_binary({oscore_window, ?VSN, High, Bits}).

%% @doc Rebuild a window, validating the file against the configured size.
%% A corrupt or inconsistent file is an error, never an empty window: an empty
%% window would silently drop replay protection for that context (ADR-037 D5).
-spec import(binary(), 1..63) -> {ok, state()} | {error, term()}.
import(Bin, Window) when is_binary(Bin) ->
    try binary_to_term(Bin, [safe]) of
        {oscore_window, ?VSN, High, Bits} ->
            check(High, Bits, Window);
        {oscore_window, Other, _, _} ->
            {error, {unsupported_vsn, Other}};
        Other ->
            {error, {unexpected_term, Other}}
    catch
        error:_ -> {error, corrupt_term}
    end;
import(_, _) ->
    {error, not_a_binary}.

check(High, Bits, Window) when High >= -1, High =< ?MAX_PIV,
                               is_integer(Bits), Bits >= 0 ->
    Limit = (1 bsl Window) - 1,
    %% Every set bit must be inside the configured window, and the bitmap must
    %% not claim a message newer than `high'.
    case Bits band (bnot Limit) =:= 0 andalso
         (High < 0 orelse Bits band 1 =/= 0) of
        true -> {ok, #{window => Window, high => High, bits => Bits,
                       advances => 0}};
        false -> {error, {inconsistent, High, Bits, Window}}
    end;
check(High, Bits, _Window) ->
    {error, {inconsistent, High, Bits}}.
