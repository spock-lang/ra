-module(ra_stale_wal_written_repro_SUITE).
-compile(nowarn_export_all).
-compile(export_all).

-include("src/ra.hrl").
-include("src/ra_server.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(N1, {n1, node()}).
-define(N2, {n2, node()}).
-define(N3, {n3, node()}).
-define(N4, {n4, node()}).

all() -> [stale_wal_written_silent_commit_safety, stale_wal_written_crashes_leader].

init_per_testcase(_TC, Config) ->
    ok = setup_log(),
    Config.

end_per_testcase(_TC, Config) ->
    meck:unload(),
    Config.

setup_log() ->
    ok = meck:new(ra_log, []),
    ok = meck:new(ra_snapshot, [passthrough]),
    ok = meck:new(ra_machine, [passthrough]),
    meck:expect(ra_snapshot, recovery_checkpoint, fun (_) -> undefined end),
    meck:expect(ra_log, init, fun ra_log_memory:init/1),
    meck:expect(ra_log, recover_snapshot, fun ra_log_memory:recover_snapshot/1),
    meck:expect(ra_log_meta, store, fun (_, U, K, V) -> put({U, K}, V), ok end),
    meck:expect(ra_log_meta, store_sync, fun (_, U, K, V) -> put({U, K}, V), ok end),
    meck:expect(ra_log_meta, fetch, fun (_, U, K) -> get({U, K}) end),
    meck:expect(ra_log_meta, fetch, fun (_, U, K, D) -> ra_lib:default(get({U, K}), D) end),
    meck:expect(ra_log, write, fun ra_log_memory:write/2),
    meck:expect(ra_log, append, fun ra_log_memory:append/2),
    meck:expect(ra_log, append_sync, fun ra_log_memory:append_sync/2),
    meck:expect(ra_log, write_sync, fun ra_log_memory:write_sync/2),
    meck:expect(ra_log, fold, fun ra_log_memory:fold/5),
    meck:expect(ra_log, fold, fun (A, B, C, D, E, _) -> ra_log_memory:fold(A, B, C, D, E) end),
    meck:expect(ra_log, sparse_read, fun ra_log_memory:sparse_read/2),
    meck:expect(ra_log, last_index_term, fun ra_log_memory:last_index_term/1),
    meck:expect(ra_log, set_last_index, fun ra_log_memory:set_last_index/2),
    meck:expect(ra_log, handle_event, fun ra_log_memory:handle_event/2),
    meck:expect(ra_log, last_written, fun ra_log_memory:last_written/1),
    meck:expect(ra_log, fetch, fun ra_log_memory:fetch/2),
    meck:expect(ra_log, fetch_term, fun ra_log_memory:fetch_term/2),
    meck:expect(ra_log, next_index, fun ra_log_memory:next_index/1),
    meck:expect(ra_log, snapshot_index_term, fun ra_log_memory:snapshot_index_term/1),
    meck:expect(ra_log, update_release_cursor, fun ra_log_memory:update_release_cursor/5),
    meck:expect(ra_log, read_config, fun ra_log_memory:read_config/1),
    meck:expect(ra_log, write_config, fun ra_log_memory:write_config/2),
    meck:expect(ra_log, delete_everything, fun ra_log_memory:delete_everything/1),
    meck:expect(ra_log, release_resources, fun ra_log_memory:release_resources/3),
    meck:expect(ra_log, can_write, fun ra_log_memory:can_write/1),
    meck:expect(ra_log, exists, fun ({Idx, Term}, L) -> case ra_log_memory:fetch_term(Idx, L) of {Term, Log} -> {true, Log}; {_, Log} -> {false, Log} end end),
    meck:expect(ra_log, overview, fun ra_log_memory:overview/1),
    meck:expect(ra_log, snapshot_state, fun ra_log_memory:snapshot_state/1),
    meck:expect(ra_log, set_snapshot_state, fun ra_log_memory:set_snapshot_state/2),
    meck:expect(ra_log, install_snapshot, fun ra_log_memory:install_snapshot/4),
    ok.

mk_server(Id, UId) ->
    Conf = #{cluster_name => test_cluster,
             id => Id,
             uid => UId,
             initial_members => [?N1, ?N2, ?N3],
             log_init_args => #{uid => UId},
             machine => {simple, fun (X, _) -> X end, undefined}},
    ra_server:recover(ra_server:init(Conf)).

usr(Val) -> {'$usr', #{ts => 0}, Val, noreply}.
entry(Idx, Term, Val) -> {Idx, Term, usr(Val)}.

written_evt(Term, {From, To}) ->
    {ra_log_event, {written, Term, ra_seq:from_list(lists:seq(From, To))}}.

setup_diverged_pending_wal(N2UncommittedIndices) ->
    N2_0 = mk_server(?N2, <<"n2_bug2">>),
    {ok, L2a} = ra_log:write([entry(1, 1, a)], maps:get(log, N2_0)),
    {L2b, _} = ra_log:handle_event({written, 1, ra_seq:from_list([1])}, L2a),
    N2Entries = [entry(I, 2, {old, I}) || I <- N2UncommittedIndices],
    {ok, L2c} = ra_log:write(N2Entries, L2b),
    N2_1 = N2_0#{current_term => 2, commit_index => 1, last_applied => 1, log => L2c},

    N1_0 = mk_server(?N1, <<"n1_bug2">>),
    {N1_1, _} = ra_server:handle_state_enter(leader, candidate, N1_0#{current_term => 4}),
    {ok, L1a} = ra_log:write([entry(1, 1, a), entry(2, 4, new2), entry(3, 4, new3)],
                             maps:get(log, N1_1)),
    {L1b, _} = ra_log:handle_event({written, 1, ra_seq:from_list([1])}, L1a),
    {L1c, _} = ra_log:handle_event({written, 4, ra_seq:from_list([2, 3])}, L1b),
    C1_0 = maps:get(cluster, N1_1),
    C1_1 = C1_0#{?N2 => (maps:get(?N2, C1_0))#{next_index => 4, match_index => 1, commit_index_sent => 1},
                 ?N3 => (maps:get(?N3, C1_0))#{next_index => 4, match_index => 1, commit_index_sent => 1}},
    N1_2 = N1_1#{log => L1c, cluster => C1_1, commit_index => 1, last_applied => 1},
    {N1_2, N2_1}.

stale_wal_written_silent_commit_safety(_Config) ->
    {N1, N2} = setup_diverged_pending_wal([2, 3]),
    HB = #heartbeat_rpc{term = 4, leader_id = ?N1, query_index = 1},
    {follower, N2_hb, _} = ra_server:handle_follower(HB, N2),
    {follower, _N2_w, Effs} = ra_server:handle_follower(written_evt(2, {2, 3}), N2_hb),
    N1Id = ?N1,
    N1Final = lists:foldl(
        fun ({cast, Dest, Msg}, Acc) when Dest =:= N1Id ->
                {leader, Acc1, _} = ra_server:handle_leader(Msg, Acc),
                Acc1;
            (_, Acc) -> Acc
        end, N1, Effs),
    ?assertEqual(1, maps:get(commit_index, N1Final)),
    ok.

stale_wal_written_crashes_leader(_Config) ->
    {N1, N2} = setup_diverged_pending_wal([2, 3, 4, 5]),
    HB = #heartbeat_rpc{term = 4, leader_id = ?N1, query_index = 1},
    {follower, N2_hb, _} = ra_server:handle_follower(HB, N2),
    {follower, _N2_w, Effs} = ra_server:handle_follower(written_evt(2, {2, 5}), N2_hb),
    N1Id = ?N1,
    N1Final = lists:foldl(
        fun ({cast, Dest, Msg}, Acc) when Dest =:= N1Id ->
                {leader, Acc1, LEffs} = ra_server:handle_leader(Msg, Acc),
                case lists:member({next_event, info, pipeline_rpcs}, LEffs) of
                    true ->
                        {leader, Acc2, _} = ra_server:handle_leader(pipeline_rpcs, Acc1),
                        Acc2;
                    false -> Acc1
                end;
            (_, Acc) -> Acc
        end, N1, Effs),
    ?assertEqual(1, maps:get(commit_index, N1Final)),
    ok.
