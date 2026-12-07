UPDATE pgqueuer_schedules SET heartbeat = NOW() WHERE id = ANY($1);
