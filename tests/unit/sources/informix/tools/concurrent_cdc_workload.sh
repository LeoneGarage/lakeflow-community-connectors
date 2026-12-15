#!/bin/bash
# Concurrent CDC workload for the demo Informix (testdb), run beside newhealth_cdc_workload.sh
# when the cycles job's concurrent_workload option is true.
#
# The NewHealth workload runs one dbaccess session at a time, and its statements commit one
# by one, so no transaction is ever open while another commits. A production log is not like
# that: transactions overlap, many write other tables before a captured one, and some stay
# open for a long time. Informix hands a transaction's BEGIN over only with its first change
# to a captured table, so such a BEGIN comes after later ones, and a session activated past
# it never delivers the transaction. This workload makes those transactions:
#
#   - Several workers, each its own session, so two or three transactions are open at every
#     commit.
#   - Most transactions first write claim_lines, which no pipeline captures, so their BEGIN
#     is logged well before it is delivered; the rest write two captured tables.
#   - Some stay open past cdc.timeout before their captured write (a TIMEOUT while they are
#     open), and a few for one to two minutes (open across a batch or an update's boundary).
#   - Each worker pauses now and then for half a minute or more, so the log goes quiet
#     between bursts.
#
# Each worker inserts rows under ids of its own (7,000,000 + worker * 100,000 + n) and
# updates and deletes only those, and updates only its own claim_lines rows, so the workers
# do not wait on each other. Every transaction ends before the duration does.
#
# Environment: CONCURRENT_CDC_WORKERS (3), CONCURRENT_CDC_DURATION_MINUTES (30),
# CONCURRENT_CDC_DBACCESS (the command transactions are piped to; "dbaccess testdb -"), and
# for a dry run CONCURRENT_CDC_SLEEP (the pause command; "sleep") and
# CONCURRENT_CDC_MAX_TRANSACTIONS (per worker; no limit).

export INFORMIXDIR=${INFORMIXDIR:-/opt/ibm/informix}
export INFORMIXSERVER=${INFORMIXSERVER:-informix}
export PATH="$INFORMIXDIR/bin:$PATH"

workers=${CONCURRENT_CDC_WORKERS:-3}
if ! [[ "$workers" =~ ^[1-9]$ ]]; then
    echo "CONCURRENT_CDC_WORKERS must be an integer between 1 and 9 (got '$workers')" >&2
    exit 1
fi
duration_minutes=${CONCURRENT_CDC_DURATION_MINUTES:-30}
dbaccess_command=${CONCURRENT_CDC_DBACCESS:-dbaccess testdb -}
lock_dir=${CONCURRENT_CDC_LOCK_DIR:-/tmp/informix-concurrent-cdc-workload.lock}
sleep_command=${CONCURRENT_CDC_SLEEP:-sleep}
max_transactions=${CONCURRENT_CDC_MAX_TRANSACTIONS:-0}
# The longest transaction this workload holds open, so none runs past the duration.
longest_seconds=130

if ! mkdir "$lock_dir" 2>/dev/null; then
    echo "Concurrent CDC workload is already running"
    exit 0
fi
trap 'rmdir "$lock_dir"' EXIT

if [ -z "${CONCURRENT_CDC_DBACCESS:-}" ]; then
    while ! echo "SELECT FIRST 1 claim_line_id FROM claim_lines;" | \
        dbaccess testdb - >/dev/null 2>&1; do
        sleep 5
    done
fi

started_at=$(date +%s)
ends_at=$((started_at + duration_minutes * 60))

pause() {
    # A random pause between $1 and $2 seconds.
    $sleep_command $(($1 + RANDOM % ($2 - $1 + 1)))
}

insert_sql() {
    local table=$1 id=$2
    case "$table" in
        archivefulfillment)
            printf "INSERT INTO archivefulfillment (entityid,fulfilled,isnewmember,createdtime,integer_value) VALUES ('CCW-%d','Y','N',CURRENT YEAR TO FRACTION(5),%d);" "$id" "$id" ;;
        tw202)
            printf "INSERT INTO tw202 VALUES ('W%07d','A%07d',TODAY-12000,'CCW Member','C','X','CCW Surname',CURRENT YEAR TO FRACTION(5));" "$id" "$id" ;;
        tw214)
            printf "INSERT INTO tw214 VALUES ('W%07d',CURRENT YEAR TO FRACTION(5));" "$id" ;;
        tw221)
            printf "INSERT INTO tw221 VALUES (TODAY,CURRENT HOUR TO FRACTION(5),'W%07d','CC','W%07d','SYD1','CCW',TODAY);" "$id" "$id" ;;
        tw221d)
            printf "INSERT INTO tw221d VALUES ('W%07d','CC','W%07d',TODAY,TODAY,'W%07d','CCW','CCW',%d.%02d,0,0,CURRENT YEAR TO FRACTION(5),TODAY,YEAR(TODAY)*100+MONTH(TODAY));" "$id" "$id" "$id" $((id % 1000)) $((id % 100)) ;;
        tw241)
            printf "INSERT INTO tw241 VALUES (%d,99,999999,999999999,'C','W%07d','CCW-AGENT-%016d',CURRENT YEAR TO FRACTION(5));" "$id" "$id" "$id" ;;
        tw901_claim_note)
            printf "INSERT INTO tw901_claim_note VALUES ('W%07d','CCW claim note %d',%d.%02d,CURRENT YEAR TO FRACTION(5));" "$id" "$id" $((id % 1000)) $((id % 100)) ;;
    esac
}

# The keyed tables a worker updates and deletes its own rows in.
keyed_predicate() {
    local table=$1 id=$2
    case "$table" in
        tw202) printf "customer='W%07d'" "$id" ;;
        tw214) printf "client='W%07d'" "$id" ;;
        tw241) printf "agt_no=%d AND sect_no=99" "$id" ;;
    esac
}

update_sql() {
    local table=$1 id=$2 assignment
    case "$table" in
        tw202) assignment="u_surname='CCW Updated',lu_time=CURRENT YEAR TO FRACTION(5)" ;;
        tw214) assignment="lu_time=CURRENT YEAR TO FRACTION(5)" ;;
        tw241) assignment="name_key='CCW UPDATED AGENT',lu_time=CURRENT YEAR TO FRACTION(5)" ;;
    esac
    printf "UPDATE %s SET %s WHERE %s;" "$table" "$assignment" "$(keyed_predicate "$table" "$id")"
}

delete_sql() {
    printf "DELETE FROM %s WHERE %s;" "$1" "$(keyed_predicate "$1" "$2")"
}

worker() {
    local w=$1 n=0 kind table id other target
    local captured=(archivefulfillment tw202 tw214 tw221 tw221d tw241 tw901_claim_note)
    local keyed=(tw202 tw214 tw241)
    # This worker's rows in each keyed table, by id.
    local -a own_tw202=() own_tw214=() own_tw241=()

    own_row() {
        # One of this worker's rows in $1, or nothing.
        local -n rows="own_$1"
        [ "${#rows[@]}" -gt 0 ] && printf '%s' "${rows[RANDOM % ${#rows[@]}]}"
    }
    forget_row() {
        local -n rows="own_$1"
        local kept=() row
        for row in "${rows[@]}"; do
            [ "$row" = "$2" ] || kept+=("$row")
        done
        rows=("${kept[@]}")
    }
    insert_row() {
        # Print an insert into $1 and remember its id when the table is keyed.
        id=$((7000000 + w * 100000 + n))
        insert_sql "$1" "$id"
        case "$1" in
            tw202) own_tw202+=("$id") ;;
            tw214) own_tw214+=("$id") ;;
            tw241) own_tw241+=("$id") ;;
        esac
    }
    uncaptured_sql() {
        printf "UPDATE claim_lines SET updated_at=CURRENT YEAR TO FRACTION(5) WHERE claim_line_id=%d;" \
            $(((w - 1) * 10000 + n % 10000 + 1))
    }

    # Each transaction is one session, fed statement by statement through a FIFO from this
    # shell, so the pauses fall inside the transaction and the ids it records stay here. A
    # session that ended early fails the writes that follow instead of ending the worker.
    local fifo db_pid
    fifo=$(mktemp -u "/tmp/concurrent-cdc-worker-$w.XXXXXX")
    mkfifo "$fifo" || return 1
    trap 'rm -f "$fifo"' RETURN
    trap '' PIPE
    local count=0
    while [ $(($(date +%s) + longest_seconds + 10)) -lt "$ends_at" ]; do
        count=$((count + 1))
        [ "$max_transactions" -gt 0 ] && [ "$count" -gt "$max_transactions" ] && break
        n=$((n + 1))
        table=${captured[RANDOM % ${#captured[@]}]}
        other=${keyed[RANDOM % ${#keyed[@]}]}
        kind=$((RANDOM % 20))
        # Open the FIFO read-write first so opening the write FD never deadlocks if
        # dbaccess exits before opening its read end, then drop the dummy read-write FD so
        # closing FD 3 delivers EOF to dbaccess and an early child exit surfaces as EPIPE.
        exec 4<>"$fifo"
        $dbaccess_command <"$fifo" 4>&- >/dev/null 2>&1 &
        db_pid=$!
        exec 3>"$fifo"
        exec 4>&-
        {
            echo "SET LOCK MODE TO WAIT 30;"
            echo "BEGIN WORK;"
        } >&3
        if [ "$kind" -lt 10 ]; then
            # An uncaptured write first, then two captured ones.
            { uncaptured_sql; echo; } >&3
            pause 0 2
            { insert_row "$table"; echo; } >&3
            pause 0 1
            n=$((n + 1))
            { insert_row "$other"; echo; } >&3
        elif [ "$kind" -lt 15 ]; then
            # Two captured tables, the second an update of an earlier row if there is one.
            { insert_row "$table"; echo; } >&3
            pause 0 2
            target=$(own_row "$other")
            if [ -n "$target" ]; then
                { update_sql "$other" "$target"; echo; } >&3
            else
                n=$((n + 1))
                { insert_row "$other"; echo; } >&3
            fi
        elif [ "$kind" -lt 17 ]; then
            # A delete of an earlier row, then an insert.
            target=$(own_row "$other")
            if [ -n "$target" ]; then
                { delete_sql "$other" "$target"; echo; } >&3
                forget_row "$other" "$target"
            fi
            pause 0 1
            { insert_row "$table"; echo; } >&3
        elif [ "$kind" -lt 19 ]; then
            # Open past cdc.timeout before the captured write.
            { uncaptured_sql; echo; } >&3
            pause 8 20
            { insert_row "$table"; echo; } >&3
        else
            # Open for one to two minutes: across a batch, or an update's boundary.
            { uncaptured_sql; echo; } >&3
            pause 45 120
            { insert_row "$table"; echo; } >&3
            pause 1 3
            target=$(own_row "$other")
            if [ -n "$target" ]; then
                { update_sql "$other" "$target"; echo; } >&3
            else
                n=$((n + 1))
                { insert_row "$other"; echo; } >&3
            fi
        fi
        echo "COMMIT WORK;" >&3
        exec 3>&-
        wait "$db_pid"
        echo "$(date -u +%H:%M:%S) worker $w transaction $n kind $kind"
        if [ $((RANDOM % 15)) -eq 0 ]; then
            # A quiet stretch.
            pause 30 90
        else
            pause 0 3
        fi
    done
    rm -f "$fifo"
}

echo "Starting concurrent CDC workload: $workers workers for $duration_minutes minutes"
for w in $(seq 1 "$workers"); do
    worker "$w" &
done
wait
echo "Concurrent CDC workload duration reached; stopping"
