package outbox

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

func RunWAL(ctx context.Context, dsn, slotName, pubName string, emit func(...any) (int, error)) error {
	replConn, err := pgconn.Connect(ctx, dsn+"&replication=database")
	if err != nil {
		return fmt.Errorf("repl connect: %w", err)
	}
	defer replConn.Close(ctx)

	if _, err := replConn.Exec(ctx, fmt.Sprintf(
		`SELECT pg_create_logical_replication_slot('%s','pgoutput')
		 WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='%s')`,
		slotName, slotName)).ReadAll(); err != nil {
		emit("create slot warn: ", err.Error())
	}
	if _, err := replConn.Exec(ctx, fmt.Sprintf(
		`CREATE PUBLICATION %s FOR TABLE outbox_unpublished`, pubName)).ReadAll(); err != nil {
		emit("create publication (likely already exists): ", err.Error())
	}

	sysident, err := pglogrepl.IdentifySystem(ctx, replConn)
	if err != nil {
		return fmt.Errorf("identify system: %w", err)
	}
	emit("repl XLogPos=", sysident.XLogPos.String(), " timeline=", sysident.Timeline)

	pluginArgs := []string{
		"proto_version '1'",
		fmt.Sprintf("publication_names '%s'", pubName),
	}
	if err := pglogrepl.StartReplication(ctx, replConn, slotName, sysident.XLogPos,
		pglogrepl.StartReplicationOptions{PluginArgs: pluginArgs}); err != nil {
		return fmt.Errorf("start replication: %w", err)
	}
	emit("WAL relay streaming on slot=", slotName, " publication=", pubName)

	clientXLogPos := sysident.XLogPos
	standbyDeadline := time.Now().Add(10 * time.Second)
	count := 0
	for {
		if ctx.Err() != nil {
			return nil
		}
		if time.Now().After(standbyDeadline) {
			if err := pglogrepl.SendStandbyStatusUpdate(ctx, replConn,
				pglogrepl.StandbyStatusUpdate{WALWritePosition: clientXLogPos}); err != nil {
				return fmt.Errorf("standby status: %w", err)
			}
			standbyDeadline = time.Now().Add(10 * time.Second)
		}

		recvCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		msg, err := replConn.ReceiveMessage(recvCtx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) {
				continue
			}
			return fmt.Errorf("receive: %w", err)
		}
		switch m := msg.(type) {
		case *pgproto3.CopyData:
			if len(m.Data) == 0 {
				continue
			}
			switch m.Data[0] {
			case pglogrepl.PrimaryKeepaliveMessageByteID:
				k, perr := pglogrepl.ParsePrimaryKeepaliveMessage(m.Data[1:])
				if perr != nil {
					return perr
				}
				if k.ReplyRequested {
					_ = pglogrepl.SendStandbyStatusUpdate(ctx, replConn,
						pglogrepl.StandbyStatusUpdate{WALWritePosition: clientXLogPos})
				}
			case pglogrepl.XLogDataByteID:
				x, perr := pglogrepl.ParseXLogData(m.Data[1:])
				if perr != nil {
					return perr
				}
				count++
				emit(fmt.Sprintf("WAL msg #%d wal_start=%s len=%d",
					count, x.WALStart.String(), len(x.WALData)))
				if x.WALStart > clientXLogPos {
					clientXLogPos = x.WALStart
				}
			}
		}
	}
}
