-module(ra_transfer_leadership_pre_vote_repro_SUITE).
-compile(nowarn_export_all).
-compile(export_all).

-include("src/ra.hrl").
-include("src/ra_server.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(N1, {n1, node()}).
-define(N2, {n2, node()}).
-define(N3, {n3, node()}).
-define(N4, {n4, node()}).

all() -> [transfer_leadership_pre_vote_election_safety].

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

transfer_leadership_pre_vote_election_safety(_Config) ->
    S0 = mk_server(?N1, <<"n1_bug1">>),
    {S1, _} = ra_server:handle_state_enter(leader, candidate, S0#{current_term => 1}),
    Log1 = element(2, ra_log:write([entry(1, 1, init)], maps:get(log, S1))),
    {Log2, _} = ra_log:handle_event({written, 1, ra_seq:from_list([1])}, Log1),
    Cluster0 = maps:get(cluster, S1),
    Cluster1 = Cluster0#{?N2 => (maps:get(?N2, Cluster0))#{next_index => 2, match_index => 1}},
    LeaderState = S1#{log => Log2, cluster => Cluster1, commit_index => 1, last_applied => 1},

    {await_condition, Await0, _} =
        ra_server:handle_leader({transfer_leadership, ?N2}, LeaderState),

    PV = #pre_vote_rpc{term = 2, token = make_ref(), candidate_id = ?N2,
                       last_log_index = 1, last_log_term = 1, machine_version = 0},
    {StateAfterPV, SAfterPV, _} = ra_server:handle_await_condition(PV, Await0),

    FinalState = case StateAfterPV of
        await_condition ->
            AER = #append_entries_rpc{term = 2, leader_id = ?N2,
                                      prev_log_index = 1, prev_log_term = 1,
                                      leader_commit = 1, entries = []},
            {St2, S2, _} = ra_server:handle_await_condition(AER, SAfterPV),
            case St2 of
                await_condition ->
                    {St3, _S3, _} = ra_server:handle_await_condition(await_condition_timeout, S2),
                    St3;
                Other -> Other
            end;
        Other -> Other
    end,
    ?assertNotEqual(leader, FinalState),
    ok.
