-module(ra_removed_member_self_vote_repro_SUITE).
-compile(nowarn_export_all).
-compile(export_all).

-include("src/ra.hrl").
-include("src/ra_server.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(N1, {n1, node()}).
-define(N2, {n2, node()}).
-define(N3, {n3, node()}).
-define(N4, {n4, node()}).

all() -> [removed_member_self_vote_election_safety].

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

removed_member_self_vote_election_safety(_Config) ->
    Mk4 = fun(Id, UId) ->
        Conf = #{cluster_name => test_cluster4,
                 id => Id, uid => UId,
                 initial_members => [?N1, ?N2, ?N3, ?N4],
                 log_init_args => #{uid => UId},
                 machine => {simple, fun (X, _) -> X end, undefined}},
        ra_server:recover(ra_server:init(Conf))
    end,
    N2_0 = Mk4(?N2, <<"n2_bug3">>),
    N4_0 = Mk4(?N4, <<"n4_bug3">>),

    NewCluster = #{?N1 => #{next_index => 1, match_index => 0, commit_index_sent => 0, query_index => 0, status => normal},
                   ?N2 => #{next_index => 1, match_index => 0, commit_index_sent => 0, query_index => 0, status => normal},
                   ?N3 => #{next_index => 1, match_index => 0, commit_index_sent => 0, query_index => 0, status => normal}},
    AERRemove = #append_entries_rpc{term = 1, leader_id = ?N2,
                                    prev_log_index = 0, prev_log_term = 0,
                                    leader_commit = 0,
                                    entries = [{1, 1, {'$ra_cluster_change', undefined, NewCluster, noreply}}]},
    {follower, N2_1, _} = ra_server:handle_follower(AERRemove, N2_0),
    {follower, N4_1, _} = ra_server:handle_follower(AERRemove, N4_0),
    ?assertNot(maps:is_key(?N4, maps:get(cluster, N4_1))),

    {pre_vote, N2_pv0, [{next_event, cast, PV2Self} | _]} =
        ra_server:handle_follower(election_timeout, N2_1),
    {pre_vote, N2_pv1, _} = ra_server:handle_pre_vote(PV2Self, N2_pv0),
    PV2Token = maps:get(pre_vote_token, N2_pv1),
    {candidate, N2_c0, [{next_event, cast, RV2Self} | _]} =
        ra_server:handle_pre_vote(#pre_vote_result{term = 1, token = PV2Token, vote_granted = true}, N2_pv1),
    {candidate, N2_c1, _} = ra_server:handle_candidate(RV2Self, N2_c0),
    {leader, #{current_term := 2}, _} =
        ra_server:handle_candidate(#request_vote_result{term = 2, vote_granted = true}, N2_c1),

    {pre_vote, N4_pv0, N4PVEffs} = ra_server:handle_follower(election_timeout, N4_1),
    {N4St1, N4_pv1} = lists:foldl(
        fun({next_event, cast, Ev}, {pre_vote, S}) ->
                {St, S1, _} = ra_server:handle_pre_vote(Ev, S), {St, S1};
           (_, Acc) -> Acc
        end, {pre_vote, N4_pv0}, N4PVEffs),
    PV4Token = maps:get(pre_vote_token, N4_pv1),
    N4FinalState = case N4St1 of
        pre_vote ->
            case ra_server:handle_pre_vote(#pre_vote_result{term = 1, token = PV4Token, vote_granted = true}, N4_pv1) of
                {candidate, N4_c0, N4CEffs} ->
                    {N4St2, N4_c1} = lists:foldl(
                        fun({next_event, cast, Ev}, {candidate, S}) ->
                                {St, S1, _} = ra_server:handle_candidate(Ev, S), {St, S1};
                           (_, Acc) -> Acc
                        end, {candidate, N4_c0}, N4CEffs),
                    case N4St2 of
                        candidate ->
                            {St3, _, _} = ra_server:handle_candidate(
                                #request_vote_result{term = 2, vote_granted = true}, N4_c1),
                            St3;
                        Other -> Other
                    end;
                {Other, _, _} -> Other
            end;
        Other -> Other
    end,
    ?assertNotEqual(leader, N4FinalState),
    ok.
