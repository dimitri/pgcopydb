/*
 * src/bin/pgcopydb/pgsql.c
 *	 API for sending SQL commands to a PostgreSQL server
 */
#include <regex.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

#include "postgres.h"
#include "postgres_fe.h"
#include "libpq-fe.h"
#include "libpq/libpq-fs.h"
#include "pqexpbuffer.h"
#include "portability/instr_time.h"
#include "access/xlog_internal.h"
#include "access/xlogdefs.h"

#if PG_MAJORVERSION_NUM >= 15
#include "common/pg_prng.h"
#endif

#include "catalog.h"
#include "cli_root.h"
#include "defaults.h"
#include "filtering.h"
#include "sql_queries.h"
#include "env_utils.h"
#include "file_utils.h"
#include "log.h"
#include "parsing_utils.h"
#include "pgsql.h"
#include "pgsql_timeline.h"
#include "pgsql_utils.h"
#include "pg_utils.h"
#include "signals.h"
#include "string_utils.h"

#if defined(LIBPQ_HAS_PIPELINING) && LIBPQ_HAS_PIPELINING
#define pqPipelineModeEnabled(conn) (PQpipelineStatus(conn) == PQ_PIPELINE_ON)
#else
#warning Compiling pgcopydb without libpq pipeline mode, available from libpq 14 and later
#define pqPipelineModeEnabled(conn) (false)
#endif

static char * ConnectionTypeToString(ConnectionType connectionType);
static void log_connection_error(PGconn *connection, int logLevel);
static void pgAutoCtlDefaultNoticeProcessor(void *arg, const char *message);
static bool pgsql_retry_open_connection(PGSQL *pgsql);

static void pgsql_handle_notifications(PGSQL *pgsql);

static void pgsql_execute_log_error(PGSQL *pgsql,
									PGresult *result,
									const char *sql,
									PQExpBuffer debugParameters,
									void *context);

static bool build_parameters_list(PQExpBuffer buffer,
								  int paramCount,
								  const char **paramValues);

static bool pg_copy_data(PGSQL *src, PGSQL *dst,
						 CopyArgs *args, CopyStats *stats,
						 void *context, CopyStatsCallback *callback);

static bool pg_copy_send_query(PGSQL *pgsql, CopyArgs *args,
							   ExecStatusType status);

static void pgcopy_log_error(PGSQL *pgsql, PGresult *res, const char *context);

static void getSequenceValue(void *ctx, PGresult *result);
static void parseLargeObjectMetadata(void *ctx, PGresult *result);

static void pgsql_stream_log_error(PGSQL *pgsql,
								   PGresult *res, const char *message);

static bool pgsqlSendFeedback(LogicalStreamClient *client,
							  LogicalStreamContext *context,
							  bool force,
							  bool replyRequested);

static bool flushAndSendFeedback(LogicalStreamClient *client,
								 LogicalStreamContext *context);

static void prepareToTerminate(LogicalStreamClient *client,
							   bool keepalive,
							   XLogRecPtr lsn);


/*
 * parseSingleValueResult is a ParsePostgresResultCB callback that reads the
 * first column of the first row of the resultset only, and parses the answer
 * into the expected C value, one of type QueryResultType.
 */
void
parseSingleValueResult(void *ctx, PGresult *result)
{
	SingleValueResultContext *context = (SingleValueResultContext *) ctx;

	context->ntuples = PQntuples(result);

	if (context->ntuples == 1)
	{
		char *value = PQgetvalue(result, 0, 0);

		/* this function is never used when we expect NULL values */
		if (PQgetisnull(result, 0, 0))
		{
			context->isNull = true;
			context->parsedOk = true;
			return;
		}

		switch (context->resultType)
		{
			case PGSQL_RESULT_BOOL:
			{
				context->boolVal = strcmp(value, "t") == 0;
				context->parsedOk = true;
				break;
			}

			case PGSQL_RESULT_INT:
			{
				if (!stringToInt(value, &context->intVal))
				{
					context->parsedOk = false;
					log_error("Failed to parse int result \"%s\"", value);
				}
				context->parsedOk = true;
				break;
			}

			case PGSQL_RESULT_BIGINT:
			{
				if (!stringToUInt64(value, &context->bigint))
				{
					context->parsedOk = false;
					log_error("Failed to parse uint64_t result \"%s\"", value);
				}
				context->parsedOk = true;
				break;
			}

			case PGSQL_RESULT_STRING:
			{
				context->strVal = strdup(value);
				context->parsedOk = true;
				break;
			}
		}
	}
}


/*
 * fetchedRows is a pgsql_execute_with_params callback function that sets a
 * SingleValueResultContext->intVal to PQntuples(result), that is how many rows
 * are fetched by the query.
 */
void
fetchedRows(void *ctx, PGresult *result)
{
	SingleValueResultContext *context = (SingleValueResultContext *) ctx;

	context->parsedOk = true;
	context->intVal = PQntuples(result);
}


/*
 * pgsql_init initializes a PGSQL struct to connect to the given database
 * URL or connection string.
 */
bool
pgsql_init(PGSQL *pgsql, char *url, ConnectionType connectionType)
{
	pgsql->connectionType = connectionType;
	pgsql->connection = NULL;

	/* set our default retry policy for interactive commands */
	(void) pgsql_set_interactive_retry_policy(&(pgsql->retryPolicy));
	if (validate_connection_string(url))
	{
		pgsql->connectionString = url;
	}
	else
	{
		return false;
	}

	/* by default we log all the SQL queries and their parameters */
	pgsql->logSQL = true;

	return true;
}


/*
 * pgsql_set_retry_policy sets the retry policy to the given maxT (maximum
 * total time spent retrying), maxR (maximum number of retries, zero when not
 * retrying at all, -1 for unbounded number of retries), and maxSleepTime to
 * cap our exponential backoff with decorrelated jitter computation.
 */
void
pgsql_set_retry_policy(ConnectionRetryPolicy *retryPolicy,
					   int maxT,
					   int maxR,
					   int maxSleepTime,
					   int baseSleepTime)
{
	retryPolicy->maxT = maxT;
	retryPolicy->maxR = maxR;
	retryPolicy->maxSleepTime = maxSleepTime;
	retryPolicy->baseSleepTime = baseSleepTime;

	/* initialize a seed for our random number generator */
#if PG_MAJORVERSION_NUM < 15
	pg_srand48(time(0));
#else
	pg_prng_seed(&(retryPolicy->prng_state), (uint64) (getpid() ^ time(NULL)));
#endif
}


/*
 * pgsql_set_interactive_retry_policy sets the retry policy to 1 minute of
 * total retrying time, unbounded number of attempts, and up to 2 seconds
 * of sleep time in between attempts.
 */
void
pgsql_set_interactive_retry_policy(ConnectionRetryPolicy *retryPolicy)
{
	(void) pgsql_set_retry_policy(retryPolicy,
								  POSTGRES_PING_RETRY_TIMEOUT,
								  -1, /* unbounded number of attempts */
								  POSTGRES_PING_RETRY_CAP_SLEEP_TIME,
								  POSTGRES_PING_RETRY_BASE_SLEEP_TIME);
}


#define min(a, b) (a < b ? a : b)

/*
 * http://c-faq.com/lib/randrange.html
 *
 * With additional protection against division-by-zero.
 */
#define random_between(R, M, N) \
	((((N) -(M) +1) == 0) \
	 ? ((M) + R / (RAND_MAX / ((N) -(M)) + 1)) \
	 : ((M) + R / (RAND_MAX / ((N) -(M) +1) + 1)))


/*
 * pick_random_sleep_time picks a random sleep time between the given policy
 * base sleep time and 3 times the previous sleep time. See below in
 * pgsql_compute_connection_retry_sleep_time for a deep dive into why we are
 * interested in this computation.
 */
static int
pick_random_sleep_time(ConnectionRetryPolicy *retryPolicy)
{
#if PG_MAJORVERSION_NUM < 15
	long random = pg_lrand48();
#else
	uint32_t random = pg_prng_uint32(&(retryPolicy->prng_state));
#endif

	return random_between(random,
						  retryPolicy->baseSleepTime,
						  retryPolicy->sleepTime * 3);
}


/*
 * pgsql_compute_connection_retry_sleep_time returns how much time to sleep
 * this time, in milliseconds.
 */
int
pgsql_compute_connection_retry_sleep_time(ConnectionRetryPolicy *retryPolicy)
{
	/*
	 * https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/
	 *
	 * Adding jitter is a small change to the sleep function:
	 *
	 *  sleep = random_between(0, min(cap, base * 2^attempt))
	 *
	 * There are a few ways to implement these timed backoff loops. Let’s call
	 * the algorithm above “Full Jitter”, and consider two alternatives. The
	 * first alternative is “Equal Jitter”, where we always keep some of the
	 * backoff and jitter by a smaller amount:
	 *
	 *  temp = min(cap, base * 2^attempt)
	 *  sleep = temp/2 + random_between(0, temp/2)
	 *
	 * The intuition behind this one is that it prevents very short sleeps,
	 * always keeping some of the slow down from the backoff.
	 *
	 * A second alternative is “Decorrelated Jitter”, which is similar to “Full
	 * Jitter”, but we also increase the maximum jitter based on the last
	 * random value.
	 *
	 *  sleep = min(cap, random_between(base, sleep*3))
	 *
	 * Which approach do you think is best?
	 *
	 * The no-jitter exponential backoff approach is the clear loser. [...]
	 *
	 * Of the jittered approaches, “Equal Jitter” is the loser. It does
	 * slightly more work than “Full Jitter”, and takes much longer. The
	 * decision between “Decorrelated Jitter” and “Full Jitter” is less clear.
	 * The “Full Jitter” approach uses less work, but slightly more time. Both
	 * approaches, though, present a substantial decrease in client work and
	 * server load.
	 *
	 * Here we implement "Decorrelated Jitter", which is better in terms of
	 * time spent, something we care to optimize for even when it means more
	 * work on the monitor side.
	 */
	int sleepTime = pick_random_sleep_time(retryPolicy);

	retryPolicy->sleepTime = min(retryPolicy->maxSleepTime, sleepTime);

	++(retryPolicy->attempts);

	return retryPolicy->sleepTime;
}


/*
 * pgsql_retry_policy_renew starts a new time budget (and a new attempts
 * budget) when the current one has been spent entirely: it allows a
 * long-running caller to retry again, maxR times within maxT, each time a
 * failure comes after the previous window has elapsed.
 */
void
pgsql_retry_policy_renew(ConnectionRetryPolicy *retryPolicy)
{
	instr_time duration;

	if (INSTR_TIME_IS_ZERO(retryPolicy->startTime))
	{
		return;
	}

	INSTR_TIME_SET_CURRENT(duration);
	INSTR_TIME_SUBTRACT(duration, retryPolicy->startTime);

	if (INSTR_TIME_GET_MILLISEC(duration) >= (retryPolicy->maxT * 1000))
	{
		INSTR_TIME_SET_ZERO(retryPolicy->startTime);
		retryPolicy->attempts = 0;
		retryPolicy->sleepTime = retryPolicy->baseSleepTime;
	}
}


/*
 * pgsql_retry_policy_expired returns true when we should stop retrying, either
 * per the policy (maxR / maxT) or because we received a signal that we have to
 * obey.
 */
bool
pgsql_retry_policy_expired(ConnectionRetryPolicy *retryPolicy)
{
	instr_time duration;

	/* Any signal is reason enough to break out from this retry loop. */
	if (asked_to_quit || asked_to_stop || asked_to_stop_fast || asked_to_reload)
	{
		return true;
	}

	/* set the first retry time when it's not been set previously */
	if (INSTR_TIME_IS_ZERO(retryPolicy->startTime))
	{
		INSTR_TIME_SET_CURRENT(retryPolicy->startTime);
	}

	INSTR_TIME_SET_CURRENT(duration);
	INSTR_TIME_SUBTRACT(duration, retryPolicy->startTime);

	/*
	 * We stop retrying as soon as we have spent all of our time budget or all
	 * of our attempts count budget, whichever comes first.
	 *
	 * maxR = 0 (zero) means no retry at all, checked before the loop
	 * maxR < 0 (zero) means unlimited number of retries
	 */
	if ((INSTR_TIME_GET_MILLISEC(duration) >= (retryPolicy->maxT * 1000)) ||
		(retryPolicy->maxR > 0 &&
		 retryPolicy->attempts >= retryPolicy->maxR))
	{
		return true;
	}

	return false;
}


/*
 * connectionTypeToString transforms a connectionType in a string to be used in
 * a user facing message.
 */
static char *
ConnectionTypeToString(ConnectionType connectionType)
{
	switch (connectionType)
	{
		case PGSQL_CONN_SOURCE:
		{
			return "source";
		}

		case PGSQL_CONN_TARGET:
		{
			return "target";
		}

		default:
		{
			return "unknown connection type";
		}
	}
}


/*
 * Finish a PGSQL client connection.
 */
void
pgsql_finish(PGSQL *pgsql)
{
	if (pgsql->connection != NULL)
	{
		if (pgsql->logSQL)
		{
			log_sql("Disconnecting from [%s] \"%s\"",
					ConnectionTypeToString(pgsql->connectionType),
					pgsql->safeURI.pguri);
		}

		PQfinish(pgsql->connection);
		pgsql->connection = NULL;

		/* cache invalidation for pgversion */
		pgsql->pgversion[0] = '\0';
		pgsql->pgversion_num = 0;

		/*
		 * When we fail to connect, on the way out we call pgsql_finish to
		 * reset the connection to NULL. We still want the callers to be able
		 * to inquire about our connection status, so refrain to reset the
		 * status.
		 */
	}

	pgsql->connectionStatementType = PGSQL_CONNECTION_SINGLE_STATEMENT;
}


/*
 * log_connection_error logs the PQerrorMessage from the given connection.
 */
static void
log_connection_error(PGconn *connection, int logLevel)
{
	/* PQerrorMessage is then "connection pointer is NULL", not helpful */
	if (connection == NULL)
	{
		return;
	}

	char *message = PQerrorMessage(connection);
	LinesBuffer lbuf = { 0 };

	if (!splitLines(&lbuf, message))
	{
		/* errors have already been logged */
		return;
	}

	for (uint64_t lineNumber = 0; lineNumber < lbuf.count; lineNumber++)
	{
		char *line = lbuf.lines[lineNumber];

		if (lineNumber == 0)
		{
			log_level(logLevel, "Connection to database failed: %s", line);
		}
		else
		{
			log_level(logLevel, "%s", line);
		}
	}
}


/*
 * pgsql_open_connection opens a PostgreSQL connection, given a PGSQL client
 * instance. If a connection is already open in the client (it's not NULL),
 * then this errors, unless we are inside a transaction opened by pgsql_begin.
 */
PGconn *
pgsql_open_connection(PGSQL *pgsql)
{
	/* we might be connected already */
	if (pgsql->connection != NULL)
	{
		if (pgsql->connectionStatementType != PGSQL_CONNECTION_MULTI_STATEMENT)
		{
			log_error("BUG: requested to open an already open connection in "
					  "non PGSQL_CONNECTION_MULTI_STATEMENT mode");
			pgsql_finish(pgsql);
			return NULL;
		}
		return pgsql->connection;
	}

	/* compute the URL without the password, we set it separately */
	if (pgsql->safeURI.pguri == NULL)
	{
		(void) parse_and_scrub_connection_string(pgsql->connectionString,
												 &(pgsql->safeURI));
	}

	if (pgsql->logSQL)
	{
		log_sql("Connecting to [%s] \"%s\"",
				ConnectionTypeToString(pgsql->connectionType),
				pgsql->safeURI.pguri);
	}

	/*
	 * Set application_name to contain the process title and pid, so that it is
	 * easier to identify our connections in pg_stat_activity.
	 *
	 * From Postgres docs: The application_name can be any string of less than
	 * NAMEDATALEN characters (64 characters in a standard build).
	 *
	 * See: https://www.postgresql.org/docs/current/runtime-config-logging.html
	 */
	const char *ps_buffer_prefix = "pgcopydb: ";
	int prefixLen = strlen(ps_buffer_prefix);

	char app_name[BUFSIZE] = { 0 };

	sformat(app_name, sizeof(app_name), "pgcopydb[%d]", getpid());

	if (strncmp(ps_buffer, ps_buffer_prefix, prefixLen) == 0)
	{
		sformat(app_name, sizeof(app_name), "%s %s",
				app_name,
				ps_buffer + prefixLen);
	}
	else
	{
		sformat(app_name, sizeof(app_name), "%s %s", app_name, ps_buffer);
	}

	/* make sure to truncate application name to NAMEDATALEN to avoid notices */
	app_name[NAMEDATALEN - 1] = '\0';

	setenv("PGAPPNAME", app_name, 1);

	/* we implement our own retry strategy */
	if (!env_exists("PGCONNECT_TIMEOUT"))
	{
		setenv("PGCONNECT_TIMEOUT", POSTGRES_CONNECT_TIMEOUT, 1);
	}

	/* register our starting time */
	INSTR_TIME_SET_CURRENT(pgsql->retryPolicy.startTime);
	INSTR_TIME_SET_ZERO(pgsql->retryPolicy.connectTime);

	/* Make a connection to the database */
	pgsql->connection = PQconnectdb(pgsql->connectionString);

	/* Check to see that the backend connection was successfully made */
	if (PQstatus(pgsql->connection) != CONNECTION_OK)
	{
		/*
		 * Implement the retry policy:
		 *
		 * First observe the maxR property: maximum retries allowed. When set
		 * to zero, we don't retry at all.
		 */
		if (pgsql->retryPolicy.maxR == 0)
		{
			INSTR_TIME_SET_CURRENT(pgsql->retryPolicy.connectTime);

			(void) log_connection_error(pgsql->connection, LOG_ERROR);

			log_error("Failed to connect to %s database at \"%s\", "
					  "see above for details",
					  ConnectionTypeToString(pgsql->connectionType),
					  pgsql->safeURI.pguri);

			pgsql->status = PG_CONNECTION_BAD;

			pgsql_finish(pgsql);
			return NULL;
		}

		/*
		 * If we reach this part of the code, the connectionType is not LOCAL
		 * and the retryPolicy has a non-zero maximum retry count. Let's retry!
		 */
		if (!pgsql_retry_open_connection(pgsql))
		{
			/* errors have already been logged */
			return NULL;
		}
	}

	INSTR_TIME_SET_CURRENT(pgsql->retryPolicy.connectTime);
	pgsql->status = PG_CONNECTION_OK;
	pgsql->sqlstate[0] = '\0';

	/* set the libpq notice receiver to integrate notifications as warnings. */
	PQsetNoticeProcessor(pgsql->connection,
						 &pgAutoCtlDefaultNoticeProcessor,
						 NULL);

	return pgsql->connection;
}


/*
 * Refrain from warning too often. The user certainly wants to know that we are
 * still trying to connect, though warning several times a second is not going
 * to help anyone. A good trade-off seems to be a warning every 30s.
 */
#define SHOULD_WARN_AGAIN(duration) \
	(INSTR_TIME_GET_MILLISEC(duration) > 30000)

/*
 * pgsql_retry_open_connection loops over a PQping call until the remote server
 * is ready to accept connections, and then connects to it and returns true
 * when it could connect, false otherwise.
 */
static bool
pgsql_retry_open_connection(PGSQL *pgsql)
{
	bool connectionOk = false;

	PGPing lastWarningMessage = PQPING_OK;
	instr_time lastWarningTime;

	INSTR_TIME_SET_ZERO(lastWarningTime);

	log_warn("Failed to connect to \"%s\", retrying until "
			 "the server is ready", pgsql->safeURI.pguri);

	/* should not happen */
	if (pgsql->retryPolicy.maxR == 0)
	{
		return false;
	}

	/* reset our internal counter before entering the retry loop */
	pgsql->retryPolicy.attempts = 1;

	while (!connectionOk)
	{
		if (pgsql_retry_policy_expired(&(pgsql->retryPolicy)))
		{
			instr_time duration;

			INSTR_TIME_SET_CURRENT(duration);
			INSTR_TIME_SUBTRACT(duration, pgsql->retryPolicy.startTime);

			(void) log_connection_error(pgsql->connection, LOG_ERROR);

			log_error("Failed to connect to \"%s\" "
					  "after %d attempts in %d ms, "
					  "pgcopydb stops retrying now",
					  pgsql->safeURI.pguri,
					  pgsql->retryPolicy.attempts,
					  (int) INSTR_TIME_GET_MILLISEC(duration));

			pgsql->status = PG_CONNECTION_BAD;
			pgsql_finish(pgsql);

			return false;
		}

		/*
		 * Now compute how much time to wait for this round, and increment how
		 * many times we tried to connect already.
		 */
		int sleep =
			pgsql_compute_connection_retry_sleep_time(&(pgsql->retryPolicy));

		/* we have milliseconds, pg_usleep() wants microseconds */
		(void) pg_usleep(sleep * 1000);

		log_sql("PQping(%s): slept %d ms on attempt %d",
				pgsql->safeURI.pguri,
				pgsql->retryPolicy.sleepTime,
				pgsql->retryPolicy.attempts);

		switch (PQping(pgsql->connectionString))
		{
			/*
			 * https://www.postgresql.org/docs/current/libpq-connect.html
			 *
			 * The server is running and appears to be accepting connections.
			 */
			case PQPING_OK:
			{
				log_sql("PQping OK after %d attempts",
						pgsql->retryPolicy.attempts);

				/*
				 * Ping is now ok, and connection is still NULL because the
				 * first attempt to connect failed. Now is a good time to
				 * establish the connection.
				 *
				 * PQping does not check authentication, so we might still fail
				 * to connect to the server.
				 */
				pgsql->connection = PQconnectdb(pgsql->connectionString);

				if (PQstatus(pgsql->connection) == CONNECTION_OK)
				{
					instr_time duration;

					INSTR_TIME_SET_CURRENT(duration);

					connectionOk = true;
					pgsql->status = PG_CONNECTION_OK;
					pgsql->retryPolicy.connectTime = duration;

					INSTR_TIME_SUBTRACT(duration, pgsql->retryPolicy.startTime);

					log_info("Successfully connected to \"%s\" "
							 "after %d attempts in %d ms.",
							 pgsql->safeURI.pguri,
							 pgsql->retryPolicy.attempts,
							 (int) INSTR_TIME_GET_MILLISEC(duration));
				}
				else
				{
					instr_time durationSinceLastWarning;

					INSTR_TIME_SET_CURRENT(durationSinceLastWarning);
					INSTR_TIME_SUBTRACT(durationSinceLastWarning, lastWarningTime);

					if (lastWarningMessage != PQPING_OK ||
						SHOULD_WARN_AGAIN(durationSinceLastWarning))
					{
						lastWarningMessage = PQPING_OK;
						INSTR_TIME_SET_CURRENT(lastWarningTime);

						/*
						 * Only show details when that's the last attempt,
						 * otherwise accept that this may happen as a transient
						 * state.
						 */
						(void) log_connection_error(pgsql->connection, LOG_SQL);

						log_sql("Failed to connect after successful ping");
					}
				}
				break;
			}

			/*
			 * https://www.postgresql.org/docs/current/libpq-connect.html
			 *
			 * The server is running but is in a state that disallows
			 * connections (startup, shutdown, or crash recovery).
			 */
			case PQPING_REJECT:
			{
				instr_time durationSinceLastWarning;

				INSTR_TIME_SET_CURRENT(durationSinceLastWarning);
				INSTR_TIME_SUBTRACT(durationSinceLastWarning, lastWarningTime);

				if (lastWarningMessage != PQPING_REJECT ||
					SHOULD_WARN_AGAIN(durationSinceLastWarning))
				{
					lastWarningMessage = PQPING_REJECT;
					INSTR_TIME_SET_CURRENT(lastWarningTime);

					log_warn(
						"The server at \"%s\" is running but is in a state "
						"that disallows connections (startup, shutdown, or "
						"crash recovery).",
						pgsql->safeURI.pguri);
				}

				break;
			}

			/*
			 * https://www.postgresql.org/docs/current/libpq-connect.html
			 *
			 * The server could not be contacted. This might indicate that the
			 * server is not running, or that there is something wrong with the
			 * given connection parameters (for example, wrong port number), or
			 * that there is a network connectivity problem (for example, a
			 * firewall blocking the connection request).
			 */
			case PQPING_NO_RESPONSE:
			{
				instr_time durationSinceStart, durationSinceLastWarning;

				INSTR_TIME_SET_CURRENT(durationSinceStart);
				INSTR_TIME_SUBTRACT(durationSinceStart,
									pgsql->retryPolicy.startTime);

				INSTR_TIME_SET_CURRENT(durationSinceLastWarning);
				INSTR_TIME_SUBTRACT(durationSinceLastWarning, lastWarningTime);

				/* no message at all the first 30s: 30000ms */
				if (SHOULD_WARN_AGAIN(durationSinceStart) &&
					(lastWarningMessage != PQPING_NO_RESPONSE ||
					 SHOULD_WARN_AGAIN(durationSinceLastWarning)))
				{
					lastWarningMessage = PQPING_NO_RESPONSE;
					INSTR_TIME_SET_CURRENT(lastWarningTime);

					log_warn(
						"The server at \"%s\" could not be contacted "
						"after %d attempts in %d ms (milliseconds). "
						"This might indicate that the server is not running, "
						"or that there is something wrong with the given "
						"connection parameters (for example, wrong port "
						"number), or that there is a network connectivity "
						"problem (for example, a firewall blocking the "
						"connection request).",
						pgsql->safeURI.pguri,
						pgsql->retryPolicy.attempts,
						(int) INSTR_TIME_GET_MILLISEC(durationSinceStart));
				}

				break;
			}

			/*
			 * https://www.postgresql.org/docs/current/libpq-connect.html
			 *
			 * No attempt was made to contact the server, because the supplied
			 * parameters were obviously incorrect or there was some
			 * client-side problem (for example, out of memory).
			 */
			case PQPING_NO_ATTEMPT:
			{
				lastWarningMessage = PQPING_NO_ATTEMPT;
				log_sql("Failed to ping server \"%s\" because of "
						"client-side problems (no attempt were made)",
						pgsql->safeURI.pguri);
				break;
			}
		}
	}

	if (!connectionOk && pgsql->connection != NULL)
	{
		INSTR_TIME_SET_CURRENT(pgsql->retryPolicy.connectTime);

		(void) log_connection_error(pgsql->connection, LOG_ERROR);
		pgsql->status = PG_CONNECTION_BAD;
		pgsql_finish(pgsql);

		return false;
	}

	return true;
}


/*
 * pgAutoCtlDefaultNoticeProcessor is our default PostgreSQL libpq Notice
 * Processing: NOTICE, WARNING, HINT etc are processed as log_warn messages by
 * default.
 */
static void
pgAutoCtlDefaultNoticeProcessor(void *arg, const char *message)
{
	LinesBuffer lbuf = { 0 };

	if (!splitLines(&lbuf, (char *) message))
	{
		/* errors have already been logged */
		return;
	}

	for (uint64_t lineNumber = 0; lineNumber < lbuf.count; lineNumber++)
	{
		const char *line = lbuf.lines[lineNumber];

		/* Map WARNING to LOG_WARN, and others to LOG_NOTICE */
		if (regexp_first_match(line, "^(WARNING:)"))
		{
			log_warn("%s", line);
		}
		else
		{
			log_notice("%s", line);
		}
	}
}


/*
 * pgsql_begin is responsible for opening a mutli statement connection and
 * opening a transaction block by issuing a 'BEGIN' query.
 */
bool
pgsql_begin(PGSQL *pgsql)
{
	/*
	 * Indicate that we're running a transaction, so that the connection is not
	 * closed after each query automatically. It also allows us to detect bugs
	 * easily. We need to do this before executing BEGIN, because otherwise the
	 * connection is closed after the BEGIN statement automatically.
	 */
	pgsql->connectionStatementType = PGSQL_CONNECTION_MULTI_STATEMENT;

	if (!pgsql_execute(pgsql, "BEGIN"))
	{
		/*
		 * We need to manually call pgsql_finish to clean up here in case of
		 * this failure, because we have set the statement type to MULTI.
		 */
		pgsql_finish(pgsql);
		return false;
	}

	return true;
}


/*
 * pgsql_rollback is responsible for issuing a 'ROLLBACK' query to an already
 * opened transaction, usually via a previous pgsql_begin() command.
 *
 * It closes the connection but leaves the error contents, if any, for the user
 * to examine should it is wished for.
 */
bool
pgsql_rollback(PGSQL *pgsql)
{
	bool result;

	if (pgsql->connectionStatementType != PGSQL_CONNECTION_MULTI_STATEMENT ||
		pgsql->connection == NULL)
	{
		log_error("BUG: call to pgsql_rollback without holding an open "
				  "multi statement connection");
		return false;
	}

	result = pgsql_execute(pgsql, "ROLLBACK");

	/*
	 * Connection might be be closed during the pgsql_execute(), notably in case
	 * of error. Be explicit and close it regardless though.
	 */
	if (pgsql->connection)
	{
		pgsql_finish(pgsql);
	}

	return result;
}


/*
 * pgsql_commit is responsible for issuing a 'COMMIT' query to an already
 * opened transaction, usually via a previous pgsql_begin() command.
 *
 * It closes the connection but leaves the error contents, if any, for the user
 * to examine should it is wished for.
 */
bool
pgsql_commit(PGSQL *pgsql)
{
	bool result;

	if (pgsql->connectionStatementType != PGSQL_CONNECTION_MULTI_STATEMENT ||
		pgsql->connection == NULL)
	{
		log_error("BUG: call to pgsql_commit() without holding an open "
				  "multi statement connection");
		if (pgsql->connection)
		{
			pgsql_finish(pgsql);
		}
		return false;
	}

	result = pgsql_execute(pgsql, "COMMIT");

	/*
	 * Connection might be be closed during the pgsql_execute(), notably in case
	 * of error. Be explicit and close it regardless though.
	 */
	if (pgsql->connection)
	{
		pgsql_finish(pgsql);
	}

	return result;
}


typedef struct PgVersionContext
{
	char sqlstate[SQLSTATE_LENGTH];
	char pgversion[PG_VERSION_STRING_MAX_LENGTH];
	int pgversion_num;
	bool parsedOk;
} PgVersionContext;


/*
 * parseVersionContext parses the result of the pgsql_server_version SQL query.
 */
static void
parseVersionContext(void *ctx, PGresult *result)
{
	PgVersionContext *context = (PgVersionContext *) ctx;
	int nTuples = PQntuples(result);
	int errors = 0;

	if (nTuples != 1)
	{
		log_error("Query returned %d rows, expected 1", nTuples);
		context->parsedOk = false;
		return;
	}

	if (PQnfields(result) != 2)
	{
		log_error("Query returned %d columns, expected 2", PQnfields(result));
		context->parsedOk = false;
		return;
	}

	/* 1. server_version */
	char *value = PQgetvalue(result, 0, 0);
	int length = strlcpy(context->pgversion, value, sizeof(context->pgversion));

	if (length >= sizeof(context->pgversion))
	{
		log_error("Postgres version string \"%s\" is %d bytes long, "
				  "the maximum expected is %zu",
				  value, length, sizeof(context->pgversion) - 1);
		++errors;
	}

	/* 2. server_version_num */
	value = PQgetvalue(result, 0, 1);

	if (!stringToInt(value, &(context->pgversion_num)))
	{
		log_error("Failed to parse Postgres server_version_num \"%s\"", value);
		++errors;
	}

	context->parsedOk = errors == 0;
}


/*
 * pgsql_server_version_num sets pgversion in the given PGSQL instance.
 */
bool
pgsql_server_version(PGSQL *pgsql)
{
	PgVersionContext context = { { 0 }, { 0 }, 0, false };

	const char *sql =
		"select current_setting('server_version'), "
		"       current_setting('server_version_num')::integer";

	/* use the cache; invalidation happens in pgsql_finish() */
	if (pgsql->pgversion_num > 0)
	{
		return true;
	}

	if (!pgsql_execute_with_params(pgsql, sql,
								   0, NULL, NULL,
								   &context, &parseVersionContext))
	{
		log_error("Failed to get Postgres server_version_num");
		return false;
	}

	strlcpy(pgsql->pgversion, context.pgversion, sizeof(pgsql->pgversion));
	pgsql->pgversion_num = context.pgversion_num;

	char *endpoint =
		pgsql->connectionType == PGSQL_CONN_SOURCE ? "SOURCE" : "TARGET";

	log_debug("[%s %d] Postgres version %s (%d)",
			  endpoint,
			  PQbackendPID(pgsql->connection),
			  pgsql->pgversion,
			  pgsql->pgversion_num);

	return true;
}


/*
 * pgsql_set_client_encoding_for_server overrides client_encoding to match the
 * server encoding when the server uses SQL_ASCII.
 *
 * COMMON_GUC_SETTINGS forces client_encoding='UTF-8' on every connection so
 * that data flows through pgcopydb as UTF-8. That is the right default for
 * most migrations (e.g. SQL_ASCII → UTF-8) because it makes Postgres validate
 * the bytes on the way out of the source.
 *
 * However when the source itself is SQL_ASCII the forced UTF-8 client encoding
 * causes COPY TO STDOUT to fail for any byte that is not valid UTF-8 (e.g.
 * 0xff), even when the target database is also SQL_ASCII and would happily
 * store those bytes. For a SQL_ASCII source we want raw bytes to pass through
 * unchanged; the target-side connection (still using client_encoding=UTF-8)
 * will then validate the data against the target encoding, which is the right
 * place for that check.
 *
 * PQparameterStatus() returns the cached value libpq received during
 * connection setup — no extra SQL query is issued.
 */
bool
pgsql_set_client_encoding_for_server(PGSQL *pgsql)
{
	const char *server_enc =
		PQparameterStatus(pgsql->connection, "server_encoding");

	if (server_enc != NULL && strcmp(server_enc, "SQL_ASCII") == 0)
	{
		log_notice("Source database server encoding is SQL_ASCII; "
				   "overriding client_encoding to SQL_ASCII so that "
				   "bytes are passed through unchanged during COPY");

		if (!pgsql_execute(pgsql, "SET client_encoding = 'SQL_ASCII'"))
		{
			return false;
		}
	}

	return true;
}


/*
 * pgsql_set_transaction calls SET ISOLATION LEVEl with the specific
 * transaction modes parameters.
 */
bool
pgsql_set_transaction(PGSQL *pgsql,
					  IsolationLevel level, bool readOnly, bool deferrable)
{
	char sql[BUFSIZE] = { 0 };

	char *isolationLevels[] = {
		"SERIALIZABLE",
		"REPEATABLE READ",
		"READ COMMITTED",
		"READ UNCOMMITTED"
	};

	int isolationLevelCount = sizeof(isolationLevels) / sizeof(char *);

	if (level < 0 || level >= isolationLevelCount)
	{
		log_error("BUG: unknown isolation level %d", level);
		return false;
	}

	sformat(sql, sizeof(sql),
			"SET TRANSACTION ISOLATION LEVEL %s, %s, %s",
			isolationLevels[level],
			readOnly ? "READ ONLY" : "READ WRITE",
			deferrable ? "DEFERRABLE" : "NOT DEFERRABLE");

	return pgsql_execute(pgsql, sql);
}


/*
 * pgsql_is_in_recovery connects to PostgreSQL and sets the is_in_recovery
 * boolean to the result of the SELECT pg_is_in_recovery() query. It returns
 * false when something went wrong doing that.
 */
bool
pgsql_is_in_recovery(PGSQL *pgsql, bool *is_in_recovery)
{
	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_BOOL, false };
	char *sql = "SELECT pg_is_in_recovery()";

	if (!pgsql_execute_with_params(pgsql, sql, 0, NULL, NULL,
								   &context, &parseSingleValueResult))
	{
		/* errors have been logged already */
		return false;
	}

	if (!context.parsedOk)
	{
		log_error("Failed to get result from pg_is_in_recovery()");
		return false;
	}

	*is_in_recovery = context.boolVal;

	return true;
}


/*
 * pgsql_has_database_privilege calls has_database_privilege() and copies the
 * result in the granted boolean pointer given.
 */
bool
pgsql_has_database_privilege(PGSQL *pgsql, const char *privilege, bool *granted)
{
	SingleValueResultContext parseContext = { { 0 }, PGSQL_RESULT_BOOL, false };

	char *sql = "select has_database_privilege(current_database(), $1);";

	int paramCount = 1;
	Oid paramTypes[1] = { TEXTOID };
	const char *paramValues[1] = { privilege };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   &parseContext, &parseSingleValueResult))
	{
		log_error("Failed to query database privileges");
		return false;
	}

	if (!parseContext.parsedOk)
	{
		log_error("Failed to query database privileges");
		return false;
	}

	*granted = parseContext.boolVal;

	return true;
}


/*
 * pgsql_has_sequence_privilege calls has_sequence_privilege() and copies the
 * result in the granted boolean pointer given.
 */
bool
pgsql_has_sequence_privilege(PGSQL *pgsql,
							 const char *seqname,
							 const char *privilege,
							 bool *granted)
{
	SingleValueResultContext parseContext = { { 0 }, PGSQL_RESULT_BOOL, false };

	char *sql = "select has_sequence_privilege($1, $2);";

	int paramCount = 2;
	Oid paramTypes[2] = { TEXTOID, TEXTOID };
	const char *paramValues[2] = { seqname, privilege };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   &parseContext, &parseSingleValueResult))
	{
		log_error("Failed to query privileges for sequence \"%s\"", seqname);
		return false;
	}

	if (!parseContext.parsedOk)
	{
		log_error("Failed to query privileges for sequence \"%s\"", seqname);
		return false;
	}

	*granted = parseContext.boolVal;

	return true;
}


/*
 * pgsql_has_table_privilege calls has_table_privilege() and copies the result
 * in the granted boolean pointer given.
 */
bool
pgsql_has_table_privilege(PGSQL *pgsql,
						  const char *tablename,
						  const char *privilege,
						  bool *granted)
{
	SingleValueResultContext parseContext = { { 0 }, PGSQL_RESULT_BOOL, false };

	char *sql = "select has_table_privilege($1, $2);";

	int paramCount = 2;
	Oid paramTypes[2] = { TEXTOID, TEXTOID };
	const char *paramValues[2] = { tablename, privilege };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   &parseContext, &parseSingleValueResult))
	{
		log_error("Failed to query privileges for table \"%s\"", tablename);
		return false;
	}

	if (!parseContext.parsedOk)
	{
		log_error("Failed to query privileges for table \"%s\"", tablename);
		return false;
	}

	*granted = parseContext.boolVal;

	return true;
}


/*
 * pgsql_get_table_relkind queries pg_class for the relkind of the given
 * qualified table name and copies it to the given char pointer. Callers
 * should pass a fully-qualified schema.table to avoid search_path surprises;
 * the regclass cast on $1 will otherwise resolve via search_path.
 */
bool
pgsql_get_table_relkind(PGSQL *pgsql, const char *qname, char *relkind)
{
	SingleValueResultContext parseContext = { { 0 }, PGSQL_RESULT_STRING, false };

	char *sql = "select relkind from pg_class where oid = $1::regclass;";

	int paramCount = 1;
	Oid paramTypes[1] = { TEXTOID };
	const char *paramValues[1] = { qname };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   &parseContext, &parseSingleValueResult))
	{
		log_error("Failed to query pg_class for relkind of table %s "
				  "(query failed: connection or permission error, or "
				  "the regclass cast did not resolve a relation)", qname);
		return false;
	}

	if (!parseContext.parsedOk)
	{
		log_error("Failed to parse relkind result for table %s "
				  "(expected 1 row, got %d)",
				  qname, parseContext.ntuples);
		return false;
	}

	*relkind = parseContext.strVal[0];

	free(parseContext.strVal);

	return true;
}


/*
 * pgsql_get_search_path runs the query "show search_path" and copies the
 * result in the given pre-allocated string buffer.
 */
bool
pgsql_get_search_path(PGSQL *pgsql, char *search_path, size_t size)
{
	char *sql = "select current_setting('search_path')";

	SingleValueResultContext parseContext = { { 0 }, PGSQL_RESULT_STRING, false };

	if (!pgsql_execute_with_params(pgsql, sql, 0, NULL, NULL,
								   &parseContext, &parseSingleValueResult))
	{
		log_error("Failed to get current search_path");
		return false;
	}

	if (!parseContext.parsedOk)
	{
		log_error("Failed to get current search_path");
		return false;
	}

	strlcpy(search_path, parseContext.strVal, size);

	return true;
}


/*
 * pgsql_set_search_path runs the query "set [ local ] search_path ..."
 */
bool
pgsql_set_search_path(PGSQL *pgsql, char *search_path, bool local)
{
	char sql[BUFSIZE] = { 0 };

	sformat(sql, sizeof(sql), "set %s search_path to %s",
			local ? "local" : "", search_path);

	if (!pgsql_execute(pgsql, sql))
	{
		log_error("Failed to set current search_path to: %s", search_path);
		return false;
	}

	return true;
}


/*
 * pgsql_prepend_search_path prepends Postgres search path with the given
 * namespace, only for the current transaction, using SET LOCAL.
 */
bool
pgsql_prepend_search_path(PGSQL *pgsql, const char *nsp)
{
	char search_path[BUFSIZE] = { 0 };

	if (!pgsql_get_search_path(pgsql, search_path, sizeof(search_path)))
	{
		/* errors have already been logged */
		return false;
	}

	if (IS_EMPTY_STRING_BUFFER(search_path))
	{
		return pgsql_set_search_path(pgsql, (char *) nsp, true);
	}
	else
	{
		char new_search_path[BUFSIZE] = { 0 };

		sformat(new_search_path, sizeof(new_search_path),
				"%s, %s",
				nsp,
				search_path);

		return pgsql_set_search_path(pgsql, new_search_path, true);
	}

	return false;
}


/*
 * pgsql_export_snapshot calls pg_export_snapshot() and copies the text into
 * the given string buffer, that must have been allocated by the caller.
 */
bool
pgsql_export_snapshot(PGSQL *pgsql, char *snapshot, size_t size)
{
	char *sql = "select pg_export_snapshot()";

	SingleValueResultContext parseContext = { { 0 }, PGSQL_RESULT_STRING, false };

	if (!pgsql_execute_with_params(pgsql, sql, 0, NULL, NULL,
								   &parseContext, &parseSingleValueResult))
	{
		log_error("Failed to export snaphost");
		return false;
	}

	if (!parseContext.parsedOk)
	{
		log_error("Failed to export snaphost");
		return false;
	}

	strlcpy(snapshot, parseContext.strVal, size);

	return true;
}


/*
 * pgsql_set_snapshot calls SET TRANSACTION SNAPSHOT with the given snapshot.
 * Before we can set a transaction snapshot though, we must set the transaction
 * isolation level. Same as pg_dump, when sharing a snapshot between worker
 * processes then REPEATABLE READ is used in there.
 */
bool
pgsql_set_snapshot(PGSQL *pgsql, char *snapshot)
{
	char sql[BUFSIZE] = { 0 };

	sformat(sql, sizeof(sql), "SET TRANSACTION SNAPSHOT '%s'", snapshot);

	return pgsql_execute(pgsql, sql);
}


/*
 * pgsql_execute opens a connection, runs a given SQL command, and closes
 * the connection again.
 *
 * We avoid persisting connection across multiple commands to simplify error
 * handling.
 */
bool
pgsql_execute(PGSQL *pgsql, const char *sql)
{
	return pgsql_execute_with_params(pgsql, sql, 0, NULL, NULL, NULL, NULL);
}


/*
 * pgsql_execute_with_params implements running a SQL query using the libpq
 * API. This API requires very careful handling of responses and return values,
 * so we have a single implementation of that client-side parts of the Postgres
 * protocol.
 *
 * Also to avoid connection leaks we automatically open and clone connection at
 * query time, unless when the connection type is
 * PGSQL_CONNECTION_MULTI_STATEMENT. See pgsql_begin() above for details.
 *
 * Finally, in some cases we want to avoid logging queries entirely: we might
 * be handling customer data so privacy rules apply.
 */
bool
pgsql_execute_with_params(PGSQL *pgsql, const char *sql, int paramCount,
						  const Oid *paramTypes, const char **paramValues,
						  void *context, ParsePostgresResultCB *parseFun)
{
	PQExpBuffer debugParameters = NULL;

	PGconn *connection = pgsql_open_connection(pgsql);

	if (connection == NULL)
	{
		return false;
	}

	bool pipelineMode = pqPipelineModeEnabled(connection);

	/* parseFun is not allowed in pipeline mode */
	if (pipelineMode && parseFun != NULL)
	{
		log_error("BUG: pgsql_execute_with_params called in pipeline mode "
				  "with a parseFun callback");
		return false;
	}

	char *endpoint =
		pgsql->connectionType == PGSQL_CONN_SOURCE ? "SOURCE" : "TARGET";

	if (pgsql->logSQL)
	{
		log_sql("[%s %d] %s;", endpoint, PQbackendPID(connection), sql);

		debugParameters = createPQExpBuffer();

		if (!build_parameters_list(debugParameters, paramCount, paramValues))
		{
			/* errors have already been logged */
			destroyPQExpBuffer(debugParameters);
			return false;
		}

		if (paramCount > 0)
		{
			log_sql("[%s %d] %s",
					endpoint,
					PQbackendPID(connection),
					debugParameters->data);
		}
	}

	int sentQuery = 0;

	if (paramCount == 0 && !pipelineMode)
	{
		sentQuery = PQsendQuery(connection, sql);
	}
	else
	{
		sentQuery = PQsendQueryParams(connection, sql,
									  paramCount, paramTypes, paramValues,
									  NULL, NULL, 0);
	}

	/*
	 * Use PQsetSingleRowMode(connection) to switch to select single-row mode
	 * and fetch only one result at a time in memory. Works with query result
	 * handlers that do not expect PQntuples() to reflect the actual number of
	 * tuples returned by the query etc.
	 */
	if (pgsql->singleRowMode)
	{
		if (PQsetSingleRowMode(connection) != 1)
		{
			log_error("Failed to select single-row mode: %s",
					  PQerrorMessage(connection));
			return false;
		}
	}

	bool done = false;
	int errors = 0;

	/* Don't fetch results in pipeline mode */
	if (!pipelineMode)
	{
		while (!done)
		{
			if (asked_to_quit || asked_to_stop || asked_to_stop_fast)
			{
				log_error("Postgres query was interrupted: %s", sql);

				destroyPQExpBuffer(debugParameters);
				(void) pgsql_finish(pgsql);

				return false;
			}

			/* this uses select() with a timeout: we're not busy looping */
			if (!pgsql_fetch_results(pgsql, &done, context, parseFun))
			{
				++errors;
				break;
			}
		}
	}

	/*
	 * 1 is returned if the command was successfully dispatched and 0 if not.
	 */
	if (sentQuery == 0 || errors > 0)
	{
		pgsql_execute_log_error(pgsql, NULL, sql, debugParameters, context);
		destroyPQExpBuffer(debugParameters);

		/*
		 * Multi statements might want to ROLLBACK and hold to the open
		 * connection for a retry step.
		 */
		if (pgsql->connectionStatementType == PGSQL_CONNECTION_SINGLE_STATEMENT)
		{
			(void) pgsql_finish(pgsql);
		}

		return false;
	}

	destroyPQExpBuffer(debugParameters);

	/* Don't clear results in pipeline mode */
	if (!pipelineMode)
	{
		clear_results(pgsql);
	}

	if (pgsql->connectionStatementType == PGSQL_CONNECTION_SINGLE_STATEMENT)
	{
		(void) pgsql_finish(pgsql);
	}

	return true;
}


/*
 * pgsql_send_with_params implements sending a SQL query using the libpq async
 * API. Use pgsql_fetch_results to see if results are available are fetch them.
 */
bool
pgsql_send_with_params(PGSQL *pgsql, const char *sql, int paramCount,
					   const Oid *paramTypes, const char **paramValues)
{
	PQExpBuffer debugParameters = NULL;

	/* we can't close the connection before we have fetched the result */
	if (pgsql->connectionStatementType != PGSQL_CONNECTION_MULTI_STATEMENT)
	{
		log_error("BUG: pgsql_send_with_params called in SINGLE statement mode");
		return false;
	}

	PGconn *connection = pgsql_open_connection(pgsql);

	if (connection == NULL)
	{
		return false;
	}

	char *endpoint =
		pgsql->connectionType == PGSQL_CONN_SOURCE ? "SOURCE" : "TARGET";

	if (pgsql->logSQL)
	{
		debugParameters = createPQExpBuffer();

		if (!build_parameters_list(debugParameters, paramCount, paramValues))
		{
			/* errors have already been logged */
			destroyPQExpBuffer(debugParameters);
			return false;
		}

		log_sql("[%s %d] %s;", endpoint, PQbackendPID(pgsql->connection), sql);

		if (paramCount > 0)
		{
			log_sql("%s", debugParameters->data);
		}
	}

	int result;

	if (paramCount == 0)
	{
		result = PQsendQuery(connection, sql);
	}
	else
	{
		result = PQsendQueryParams(connection, sql,
								   paramCount, paramTypes, paramValues,
								   NULL, NULL, 0);
	}

	if (result == 0)
	{
		char *message = PQerrorMessage(connection);

		LinesBuffer lbuf = { 0 };

		if (!splitLines(&lbuf, message))
		{
			/* errors have already been logged */
			return false;
		}

		/*
		 * PostgreSQL Error message might contain several lines. Log each of
		 * them as a separate ERROR line here.
		 */
		for (uint64_t lineNumber = 0; lineNumber < lbuf.count; lineNumber++)
		{
			log_error("[%s %d] %s",
					  endpoint,
					  PQbackendPID(pgsql->connection),
					  lbuf.lines[lineNumber]);
		}

		if (pgsql->logSQL)
		{
			log_error("SQL query: %s", sql);
			log_error("SQL params: %s", debugParameters->data);
		}

		destroyPQExpBuffer(debugParameters);
		clear_results(pgsql);

		return false;
	}

	destroyPQExpBuffer(debugParameters);

	return true;
}


/*
 * pgsql_fetch_results is used to fetch the results of a SQL query that was
 * sent using the libpq async protocol with the pgsql_send_with_params
 * function.
 *
 * When the result is ready, the parseFun is called to parse the results as
 * when using pgsql_execute_with_params.
 */
bool
pgsql_fetch_results(PGSQL *pgsql, bool *done,
					void *context, ParsePostgresResultCB *parseFun)
{
	int r;
	PGconn *conn = pgsql->connection;

	*done = false;

	if (PQsocket(conn) < 0)
	{
		(void) pgsql_stream_log_error(pgsql, NULL, "invalid socket");

		clear_results(pgsql);
		pgsql_finish(pgsql);

		return false;
	}

	fd_set input_mask;
	struct timeval timeout;
	struct timeval *timeoutptr = NULL;

	/* sleep for 1ms to wait for input on the Postgres socket */
	timeout.tv_sec = 0;
	timeout.tv_usec = 1000;
	timeoutptr = &timeout;

	FD_ZERO(&input_mask);
	FD_SET(PQsocket(conn), &input_mask);

	r = select(PQsocket(conn) + 1, &input_mask, NULL, NULL, timeoutptr);

	if (r == 0 || (r < 0 && errno == EINTR))
	{
		/* got a timeout or signal. The caller will get back later. */
		return true;
	}
	else if (r < 0)
	{
		(void) pgsql_stream_log_error(pgsql, NULL, "select failed: %m");

		clear_results(pgsql);
		pgsql_finish(pgsql);

		return false;
	}

	/* Else there is actually data on the socket */
	if (PQconsumeInput(conn) == 0)
	{
		(void) pgsql_stream_log_error(
			pgsql,
			NULL,
			"Failed to get async query results");
		return false;
	}

	/* Only collect the results when we know the server is ready for it */
	if (PQisBusy(conn) == 0)
	{
		PGresult *result = NULL;

		bool firstResult = true;

		/*
		 * When we got clearance that libpq did fetch the Postgres query result
		 * in its internal buffers, we process the result without checking for
		 * interrupts.
		 *
		 * The reason is that pgcopydb relies internally on signaling sibling
		 * processes to terminate at several places, including logical
		 * replication client and operating mode management. It's better for
		 * the code that we process the already available query result now and
		 * let the callers check for interrupts (asked_to_stop and friends).
		 */
		while ((result = PQgetResult(conn)) != NULL)
		{
			/* remember to check PQnotifies after each PQgetResult or PQexec */
			(void) pgsql_handle_notifications(pgsql);

			if (!is_response_ok(result))
			{
				pgsql_execute_log_error(pgsql, result, NULL, NULL, context);
				return false;
			}

			/*
			 * From Postgres docs:
			 *
			 * If the query returns any rows, they are returned as individual
			 * PGresult objects, which look like normal query results except
			 * for having status code PGRES_SINGLE_TUPLE instead of
			 * PGRES_TUPLES_OK. After the last row, or immediately if the query
			 * returns zero rows, a zero-row object with status PGRES_TUPLES_OK
			 * is returned; this is the signal that no more rows will arrive.
			 */
			if (parseFun != NULL)
			{
				bool skipCallback =
					!firstResult &&
					pgsql->singleRowMode &&
					PQntuples(result) == 0 &&
					PQresultStatus(result) == PGRES_TUPLES_OK;

				if (!skipCallback)
				{
					(*parseFun)(context, result);
				}
			}

			PQclear(result);

			if (firstResult)
			{
				firstResult = false;
			}
		}

		*done = true;

		PQclear(result);
		clear_results(pgsql);
	}

	return true;
}


/*
 * pgsql_enable_pipeline_mode enables the pipeline mode in the given PGSQL
 * connection. It also sets the connection to non-blocking mode.
 */
bool
pgsql_enable_pipeline_mode(PGSQL *pgsql)
{
#if defined(LIBPQ_HAS_PIPELINING) && LIBPQ_HAS_PIPELINING
	PGconn *conn = pgsql_open_connection(pgsql);

	if (conn == NULL)
	{
		return false;
	}

	if (PQpipelineStatus(conn) == PQ_PIPELINE_ON)
	{
		log_error("BUG: pgsql_enable_pipeline_mode called with connection "
				  "already in pipeline mode");
		return false;
	}

	/* enter pipeline mode */
	if (PQenterPipelineMode(conn) != 1)
	{
		(void) pgcopy_log_error(pgsql, NULL, "Failed to enter pipeline");
		return false;
	}

	/* set non-blocking mode */
	if (PQsetnonblocking(conn, 1) != 0)
	{
		(void) pgcopy_log_error(pgsql, NULL, "Failed to set non-blocking mode");
		return false;
	}

	log_trace("Enabled pipeline mode");
	return true;
#else
	static bool warned = false;

	if (!warned)
	{
		log_warn("Skipping libpq pipeline mode optimisation because pgcopydb "
				 "was built with libpq " PG_MAJORVERSION
				 ", pipeline mode is available since libpq 14");

		warned = true;
	}

	return true;
#endif
}


/*
 * pgsql_flush_pipeline syncs the pipeline when the connection is in pipeline
 * mode, and does nothing when it is not.
 *
 * Callers that just need "everything queued so far has reached the server and
 * its result has been checked" use this rather than pgsql_sync_pipeline, which
 * treats a connection that is not pipelined as a bug.
 */
bool
pgsql_flush_pipeline(PGSQL *pgsql)
{
	if (pgsql->connection == NULL)
	{
		return true;
	}

	if (!pqPipelineModeEnabled(pgsql->connection))
	{
		return true;
	}

	return pgsql_sync_pipeline(pgsql);
}


/*
 * pgsql_sync_pipeline drains the pipeline by sending a SYNC message and
 * reads results until we get a PGRES_PIPELINE_SYNC result.
 */
bool
pgsql_sync_pipeline(PGSQL *pgsql)
{
#if defined(LIBPQ_HAS_PIPELINING) && LIBPQ_HAS_PIPELINING
	PGconn *conn = pgsql->connection;

	if (conn == NULL)
	{
		log_error("BUG: pgsql_sync_pipeline called with NULL connection");
		return false;
	}

	log_trace("Start pipeline sync");

	if (PQpipelineStatus(conn) != PQ_PIPELINE_ON)
	{
		log_error("BUG: Connection is not in pipeline mode");
		return false;
	}

	if (PQisnonblocking(conn) == 0)
	{
		log_error("BUG: Connection is not in non-blocking mode");
		return false;
	}

	if (PQpipelineSync(conn) != 1)
	{
		(void) pgcopy_log_error(pgsql, NULL, "Failed send sync pipeline");
		return false;
	}

	int sock = PQsocket(conn);

	if (sock < 0)
	{
		(void) pgcopy_log_error(pgsql, NULL, "Failed to get socket for pipeline sync");
		return false;
	}

	bool syncReceived = false;

	/*
	 * PQpipelineSync() might clear the select read readiness, so we need to
	 * consume the input on the first iteration.
	 *
	 * The next iterations will consume input only when select() returns read
	 * readiness.
	 */
	bool readyToConsume = true;

	int results = 0;

	/*
	 * This implementation is based on the following libpq pipeline test,
	 * https://github.com/postgres/postgres/blob/a68159ff2b32f290b1136e2940470d50b8491301/src/test/modules/libpq_pipeline/libpq_pipeline.c#L1967-L2023
	 */
	while (!syncReceived)
	{
		if (asked_to_quit || asked_to_stop || asked_to_stop_fast)
		{
			log_error("Pipeline sync was interrupted");

			clear_results(pgsql);
			pgsql_finish(pgsql);

			return false;
		}

		/*
		 * PQsendQueryParams()/PQpipelineSync() only attempt a best-effort,
		 * non-blocking flush: on a backed-up connection -- exactly what a
		 * large batch produces, see APPLY_PIPELINE_SYNC_MAX_PENDING_TXNS in
		 * ld_apply.c -- they can leave the Sync message itself (and
		 * whatever was queued ahead of it) sitting unsent in libpq's own
		 * output buffer when the kernel socket buffer is full. Nothing
		 * else in this loop ever retries that flush, so without this, a
		 * saturated connection deadlocks: the server has nothing left to
		 * answer because the Sync message never actually reached it, and
		 * waiting on read-readiness alone spins forever. PQflush() returns
		 * 1 while output remains buffered, 0 once it is all on the wire.
		 */
		int flushed = PQflush(conn);

		if (flushed < 0)
		{
			(void) pgcopy_log_error(pgsql, NULL, "Failed to flush pipeline socket");
			return false;
		}

		/*
		 * PQisBusy will not itself attempt to read data from the server;
		 * therefore PQconsumeInput must be invoked first, or the busy state
		 * will never end.
		 * Reference: https://www.postgresql.org/docs/current/libpq-async.html
		 */
		if (readyToConsume || PQisBusy(conn) == 1)
		{
			if (PQconsumeInput(conn) == 0)
			{
				(void) pgsql_stream_log_error(pgsql, NULL, "Failed to consume input");
				return false;
			}

			/*
			 * On pipeline mode, we are not worried about the order of
			 * the notifications, we just want to consume them to avoid
			 * filling the notification buffer.
			 */
			(void) pgsql_handle_notifications(pgsql);
		}

		/*
		 * Read results when the command is not busy.
		 */
		while (PQisBusy(conn) == 0)
		{
			PGresult *res = PQgetResult(conn);

			if (res == NULL)
			{
				/*
				 * NULL represents a end of result for a single query, but we are
				 * in pipeline mode and we can have multiple results.
				 *
				 * We need to continue consuming until we get a SYNC message.
				 */

				continue;
			}

			results++;

			ExecStatusType resultStatus = PQresultStatus(res);

			if (resultStatus == PGRES_PIPELINE_SYNC)
			{
				syncReceived = true;

				log_trace("Received pipeline sync. Total results: %d", results);

				PQclear(res);

				break;
			}

			if (!is_response_ok(res))
			{
				(void) pgcopy_log_error(pgsql, res, "Failed to receive pipeline sync");
				return false;
			}

			PQclear(res);
		}

		/*
		 * The Sync came back in what we already had: there is nothing left to
		 * wait for.  Without this the select() below runs once more, and with
		 * no more data coming it always sits out its whole timeout, which
		 * made every pipeline sync cost 10ms on top of the round trip.
		 */
		if (syncReceived)
		{
			break;
		}

		/*
		 * We need to wait for the socket to be ready for reading, otherwise
		 * select() will return immediately and we will busy loop. When
		 * PQflush() above reported unsent output still buffered, also wait
		 * for write-readiness so the next iteration's PQflush() can make
		 * progress draining it (see the comment on that call above).
		 */
		fd_set input_mask;
		fd_set output_mask;
		struct timeval timeout;
		struct timeval *timeoutptr = NULL;

		/* sleep for 10ms to wait for input on the Postgres socket */
		timeout.tv_sec = 0;
		timeout.tv_usec = 10000;
		timeoutptr = &timeout;

		FD_ZERO(&input_mask);
		FD_SET(sock, &input_mask);

		FD_ZERO(&output_mask);

		if (flushed > 0)
		{
			FD_SET(sock, &output_mask);
		}

		int r = select(sock + 1,
					   &input_mask,
					   flushed > 0 ? &output_mask : NULL,
					   NULL,
					   timeoutptr);

		if (r == 0 || (r < 0 && errno == EINTR))
		{
			/* got a timeout or signal. The caller will get back later. */
			readyToConsume = false;

			continue;
		}
		else if (r < 0)
		{
			(void) pgcopy_log_error(pgsql, NULL, "select failed: %m");

			clear_results(pgsql);
			pgsql_finish(pgsql);

			return false;
		}

		/* Else there is actually data on the socket */
		readyToConsume = true;
	}

	/* update the last pipeline sync time */
	pgsql->pipelineSyncTime = time(NULL);

	log_trace("Endof pipeline sync");

	return true;
#else
	static bool warned = false;

	if (!warned)
	{
		log_warn("Skipping libpq pipeline mode optimisation because pgcopydb "
				 "was built with libpq " PG_MAJORVERSION
				 ", pipeline mode is available since libpq 14");

		warned = true;
	}

	return true;
#endif
}


/*
 * pgsql_prepare implements server-side prepared statements by using the
 * Postgres protocol prepare/bind/execute messages. Use with
 * pgsql_execute_prepared().
 */
bool
pgsql_prepare(PGSQL *pgsql, const char *name, const char *sql,
			  int paramCount, const Oid *paramTypes)
{
	PGconn *connection = pgsql_open_connection(pgsql);

	if (connection == NULL)
	{
		return false;
	}

	bool pipelineMode = pqPipelineModeEnabled(connection);

	char *endpoint =
		pgsql->connectionType == PGSQL_CONN_SOURCE ? "SOURCE" : "TARGET";

	if (pgsql->logSQL)
	{
		log_sql("[%s %d] PREPARE %s AS %s;",
				endpoint, PQbackendPID(connection), name, sql);
	}

	PGresult *result = NULL;
	bool ok = false;

	if (pipelineMode)
	{
		ok = PQsendPrepare(connection, name, sql, paramCount, paramTypes) != 0;
	}
	else
	{
		result = PQprepare(connection, name, sql, paramCount, paramTypes);

		ok = is_response_ok(result);
	}

	if (!ok)
	{
		pgsql_execute_log_error(pgsql, result, sql, NULL, NULL);

		/*
		 * Multi statements might want to ROLLBACK and hold to the open
		 * connection for a retry step.
		 */
		if (pgsql->connectionStatementType == PGSQL_CONNECTION_SINGLE_STATEMENT)
		{
			(void) pgsql_finish(pgsql);
		}

		return false;
	}

	/* Don't clear results in pipeline mode */
	if (!pipelineMode)
	{
		PQclear(result);
		clear_results(pgsql);
	}

	if (pgsql->connectionStatementType == PGSQL_CONNECTION_SINGLE_STATEMENT)
	{
		(void) pgsql_finish(pgsql);
	}

	return true;
}


/*
 * pgsql_prepare implements server-side prepared statements by using the
 * Postgres protocol prepare/bind/execute messages. Use with
 * pgsql_prepare().
 */
bool
pgsql_execute_prepared(PGSQL *pgsql, const char *name,
					   int paramCount, const char **paramValues,
					   void *context, ParsePostgresResultCB *parseFun)
{
	PQExpBuffer debugParameters = NULL;

	PGconn *connection = pgsql_open_connection(pgsql);

	if (connection == NULL)
	{
		return false;
	}

	bool pipelineMode = pqPipelineModeEnabled(connection);

	/* parseFun is not allowed in pipeline mode */
	if (pipelineMode && parseFun != NULL)
	{
		log_error("BUG: pgsql_execute_prepared called in pipeline mode "
				  "with a parseFun callback");
		return false;
	}

	char *endpoint =
		pgsql->connectionType == PGSQL_CONN_SOURCE ? "SOURCE" : "TARGET";

	if (pgsql->logSQL)
	{
		debugParameters = createPQExpBuffer();

		if (!build_parameters_list(debugParameters, paramCount, paramValues))
		{
			/* errors have already been logged */
			destroyPQExpBuffer(debugParameters);
			return false;
		}

		log_sql("[%s %d] EXECUTE %s;",
				endpoint, PQbackendPID(connection), name);

		if (paramCount > 0)
		{
			log_sql("[%s %d] %s",
					endpoint,
					PQbackendPID(connection),
					debugParameters->data);
		}
	}

	PGresult *result = NULL;
	bool ok = false;

	if (pipelineMode)
	{
		ok = PQsendQueryPrepared(connection, name,
								 paramCount, paramValues,
								 NULL, NULL, 0) != 0;
	}
	else
	{
		result = PQexecPrepared(connection, name,
								paramCount, paramValues,
								NULL, NULL, 0);

		ok = is_response_ok(result);
	}

	if (!ok)
	{
		char sql[BUFSIZE] = { 0 };
		sformat(sql, sizeof(sql), "EXECUTE %s;", name);

		pgsql_execute_log_error(pgsql, result, sql, debugParameters, context);
		destroyPQExpBuffer(debugParameters);

		/*
		 * Multi statements might want to ROLLBACK and hold to the open
		 * connection for a retry step.
		 */
		if (pgsql->connectionStatementType == PGSQL_CONNECTION_SINGLE_STATEMENT)
		{
			(void) pgsql_finish(pgsql);
		}

		return false;
	}

	if (parseFun != NULL)
	{
		(*parseFun)(context, result);
	}

	destroyPQExpBuffer(debugParameters);

	/* Don't clear results in pipeline mode */
	if (!pipelineMode)
	{
		PQclear(result);
		clear_results(pgsql);
	}

	if (pgsql->connectionStatementType == PGSQL_CONNECTION_SINGLE_STATEMENT)
	{
		(void) pgsql_finish(pgsql);
	}

	return true;
}


/*
 * pgsql_execute_log_error logs an error when !is_response_ok(result).
 */
static void
pgsql_execute_log_error(PGSQL *pgsql,
						PGresult *result,
						const char *sql,
						PQExpBuffer debugParameters,
						void *context)
{
	char *sqlstate = NULL;

	if (result != NULL)
	{
		sqlstate = PQresultErrorField(result, PG_DIAG_SQLSTATE);

		if (sqlstate)
		{
			strlcpy(pgsql->sqlstate, sqlstate, sizeof(pgsql->sqlstate));
		}
	}

	char *endpoint =
		pgsql->connectionType == PGSQL_CONN_SOURCE ? "SOURCE" : "TARGET";

	/*
	 * PostgreSQL Error message might contain several lines. Log each of
	 * them as a separate ERROR line here.
	 */
	char *message = PQerrorMessage(pgsql->connection);

	LinesBuffer lbuf = { 0 };

	/*
	 * PostgreSQL error message could be a static memory area in the
	 * code, in which case we are not allowed to edit the text and inject
	 * newlines. Duplicate the memory area before manipulating it.
	 *
	 * Also, because we use the Boehm GC lib, refrain from manually calling
	 * free() on the newly allocated memory area.
	 */
	if (message != NULL)
	{
		/* make sure message is writable by splitLines */
		message = strdup(message);
	}

	if (!splitLines(&lbuf, message))
	{
		/* errors have already been logged */
		return;
	}

	for (uint64_t lineNumber = 0; lineNumber < lbuf.count; lineNumber++)
	{
		log_error("[%s %d] %s",
				  endpoint,
				  PQbackendPID(pgsql->connection),
				  lbuf.lines[lineNumber]);
	}

	if (pgsql->logSQL)
	{
		/* when using send/fetch async queries, fetch doesn't have the sql */
		if (sql != NULL)
		{
			log_error("[%s %d] SQL query: %s",
					  endpoint,
					  PQbackendPID(pgsql->connection),
					  sql);
		}

		if (debugParameters != NULL)
		{
			log_error("[%s %d] SQL params: %s",
					  endpoint,
					  PQbackendPID(pgsql->connection),
					  debugParameters->data);
		}
	}

	/* now stash away the SQL STATE if any */
	if (context && sqlstate)
	{
		AbstractResultContext *ctx = (AbstractResultContext *) context;

		strlcpy(ctx->sqlstate, sqlstate, SQLSTATE_LENGTH);
	}

	/* if we get a connection exception, track that */
	if (sqlstate &&
		strncmp(sqlstate, STR_ERRCODE_CLASS_CONNECTION_EXCEPTION, 2) == 0)
	{
		pgsql->status = PG_CONNECTION_BAD;
	}

	if (result != NULL)
	{
		PQclear(result);
	}
	clear_results(pgsql);
}


/*
 * build_parameters_list builds a string representation of the SQL query
 * parameter list given.
 */
static bool
build_parameters_list(PQExpBuffer buffer,
					  int paramCount, const char **paramValues)
{
	if (buffer == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		return false;
	}

	if (paramCount > 0)
	{
		int paramIndex = 0;

		for (paramIndex = 0; paramIndex < paramCount; paramIndex++)
		{
			const char *value = paramValues[paramIndex];

			if (paramIndex > 0)
			{
				appendPQExpBuffer(buffer, ", ");
			}

			if (value == NULL)
			{
				appendPQExpBuffer(buffer, "NULL");
			}
			else
			{
				appendPQExpBuffer(buffer, "'%s'", value);
			}
		}

		if (PQExpBufferBroken(buffer))
		{
			log_error("Failed to create log message for SQL query parameters: "
					  "out of memory");
			destroyPQExpBuffer(buffer);
			return false;
		}
	}

	return true;
}


/*
 * is_response_ok returns whether the query result is a correct response
 * (not an error or failure).
 */
bool
is_response_ok(PGresult *result)
{
	ExecStatusType resultStatus = PQresultStatus(result);

	bool ok =
		resultStatus == PGRES_SINGLE_TUPLE ||
		resultStatus == PGRES_TUPLES_OK ||
		resultStatus == PGRES_COPY_BOTH ||
		resultStatus == PGRES_COMMAND_OK;

	if (!ok)
	{
		log_debug("Postgres result status is %s", PQresStatus(resultStatus));
	}

	return ok;
}


/*
 * is_connection_error returns true if we have a client-side connection error
 * or a server-side reported connection issue, wherein the PGSQL sqlstate
 * belongs to:
 *
 *   Class 08 — Connection Exception.
 *
 * https://www.postgresql.org/docs/current/errcodes-appendix.html
 *
 * 08000	connection_exception
 * 08003	connection_does_not_exist
 * 08006	connection_failure
 * 08001	sqlclient_unable_to_establish_sqlconnection
 * 08004	sqlserver_rejected_establishment_of_sqlconnection
 * 08007	transaction_resolution_unknown
 * 08P01	protocol_violation
 */
#define SQLSTATE_IS_CONNECTION_EXCEPTION(pgsql) \
	(pgsql->sqlstate[0] == '0' && pgsql->sqlstate[1] == '8')

bool
pgsql_state_is_connection_error(PGSQL *pgsql)
{
	return pgsql->connection != NULL &&
		   (PQstatus(pgsql->connection) == CONNECTION_BAD ||
			SQLSTATE_IS_CONNECTION_EXCEPTION(pgsql));
}


/*
 * clear_results consumes results on a connection until NULL is returned.
 * If an error is returned it returns false.
 */
bool
clear_results(PGSQL *pgsql)
{
	PGconn *connection = pgsql->connection;

	if (PQstatus(connection) == CONNECTION_BAD)
	{
		pgsql_finish(pgsql);
		return false;
	}

	while (true)
	{
		if (asked_to_quit || asked_to_stop || asked_to_stop_fast)
		{
			pgsql_finish(pgsql);
			return false;
		}

		/*
		 * Per Postgres documentation: You should, however, remember to check
		 * PQnotifies after each PQgetResult or PQexec, to see if any
		 * notifications came in during the processing of the command.
		 *
		 * Before calling clear_results(), we called PQgetResult().
		 */
		(void) pgsql_handle_notifications(pgsql);

		PGresult *result = PQgetResult(connection);

		if (result == NULL)
		{
			/* one last time */
			(void) pgsql_handle_notifications(pgsql);
			break;
		}

		if (!is_response_ok(result))
		{
			LinesBuffer lbuf = { 0 };
			char *pqmessage = PQerrorMessage(connection);

			if (!splitLines(&lbuf, pqmessage))
			{
				/* errors have already been logged */
				return false;
			}

			for (uint64_t lineNumber = 0; lineNumber < lbuf.count; lineNumber++)
			{
				log_error("[Postgres] %s", lbuf.lines[lineNumber]);
			}

			PQclear(result);
			pgsql_finish(pgsql);
			return false;
		}

		PQclear(result);
	}

	return true;
}


/*
 * pgsql_handle_notifications check PQnotifies when a PGSQL notificationChannel
 * has been set. Then if the parsed notification is from the
 * notificationGroupId we set notificationReceived and also log the
 * notification.
 *
 * This allow another part of the code to later know that some notifications
 * have been received.
 */
static void
pgsql_handle_notifications(PGSQL *pgsql)
{
	PGconn *connection = pgsql->connection;
	PGnotify *notify;

	if (PQconsumeInput(connection) == 0)
	{
		char *message = PQerrorMessage(pgsql->connection);
		log_error("Failed to process Postgres notifications: %s", message);
		return;
	}

	/* consume all notifications, even when there is no function registered */
	while ((notify = PQnotifies(connection)) != NULL)
	{
		log_trace("pgsql_handle_notifications: \"%s\"", notify->extra);

		if (pgsql->notificationProcessFunction == NULL)
		{
			PQfreemem(notify);
			continue;
		}

		if ((*pgsql->notificationProcessFunction)(pgsql->notificationGroupId,
												  pgsql->notificationNodeId,
												  notify->relname,
												  notify->extra))
		{
			/* mark that we received some notifications */
			pgsql->notificationReceived = true;
		}

		PQfreemem(notify);
	}
}


/*
 * validate_connection_string takes a connection string and parses it with
 * libpq, varifying that it's well formed and usable.
 */
bool
validate_connection_string(const char *connectionString)
{
	char *errorMessage = NULL;

	PQconninfoOption *connInfo = PQconninfoParse(connectionString, &errorMessage);
	if (connInfo == NULL)
	{
		log_error("Failed to parse connection string \"%s\": %s ",
				  connectionString, errorMessage);
		PQfreemem(errorMessage);
		return false;
	}

	PQconninfoFree(connInfo);

	return true;
}


/*
 * pgsql_lock_table runs a LOCK command with given lockmode.
 */
bool
pgsql_lock_table(PGSQL *pgsql, const char *qname, const char *lockmode)
{
	char sql[BUFSIZE] = { 0 };

	sformat(sql, sizeof(sql), "LOCK TABLE ONLY %s IN %s MODE", qname, lockmode);

	/* this is an internal operation, not meaningful from the outside */
	log_sql("%s", sql);

	return pgsql_execute(pgsql, sql);
}


/*
 * pgsql_truncate executes the TRUNCATE command on the given quoted relation
 * name qname, in the given Postgres connection.
 *
 * When the target relation is a partitioned table (relkind 'p') we issue
 * TRUNCATE without ONLY: Postgres rejects TRUNCATE ONLY on partitioned tables
 * with "cannot truncate only a partitioned table". This handles the asymmetric
 * case where the source has a flat table but the target is partitioned. The
 * source-side partition filter (PR #863) only handles the symmetric case where
 * both source and target are partitioned, so this runtime check covers the gap.
 *
 * The caller passes the target's relkind (looked up via
 * pgsql_get_table_relkind). Callers that don't know it look it up themselves
 * to keep this function predictable and side-effect-free.
 */
bool
pgsql_truncate(PGSQL *pgsql, const char *qname, char relkind,
			   const char *datname)
{
	char sql[BUFSIZE] = { 0 };

	if (relkind == 'p')
	{
		sformat(sql, sizeof(sql), "TRUNCATE %s", qname);
	}
	else
	{
		sformat(sql, sizeof(sql), "TRUNCATE ONLY %s", qname);
	}

	/* this being more like a DDL operation, proper log level is NOTICE */
	if (datname != NULL && datname[0] != '\0')
	{
		log_notice("%s: %s", datname, sql);
	}
	else
	{
		log_notice("%s", sql);
	}

	return pgsql_execute(pgsql, sql);
}


/*
 * pg_copy implements a COPY operation from a source Postgres instance (src) to
 * a target Postgres instance (dst), for the data found in the table referenced
 * by the qualified identifier name srcQname on the source, into the table
 * referenced by the qualified identifier name dstQname on the target.
 */
bool
pg_copy(PGSQL *src, PGSQL *dst,
		CopyArgs *args, CopyStats *stats,
		void *context, CopyStatsCallback *callback)
{
	bool srcConnIsOurs = src->connection == NULL;
	if (!pgsql_open_connection(src))
	{
		return false;
	}

	bool dstConnIsOurs = dst->connection == NULL;
	if (!pgsql_open_connection(dst))
	{
		/* errors have already been logged */
		if (srcConnIsOurs)
		{
			pgsql_finish(src);
		}
		return false;
	}

	bool result = pg_copy_data(src, dst, args, stats, context, callback);

	if (srcConnIsOurs)
	{
		pgsql_finish(src);
	}

	if (dstConnIsOurs)
	{
		pgsql_finish(dst);
	}

	return result;
}


/*
 * pg_copy_data implements the core of pg_copy. That is, COPY operation from a
 * source Postgres instance (src) to a target Postgres instance (dst). It
 * expects src and dst are opened connection and doesn't manage their lifetime.
 */
static bool
pg_copy_data(PGSQL *src, PGSQL *dst,
			 CopyArgs *args, CopyStats *stats,
			 void *context, CopyStatsCallback *callback)
{
	PGconn *srcConn = src->connection;
	PGconn *dstConn = dst->connection;

	if (!pgsql_begin(dst))
	{
		return false;
	}

	/*
	 * Look up the target relkind once: TRUNCATE and COPY FREEZE both need it
	 * to avoid Postgres errors on partitioned tables. '\0' on lookup failure
	 * falls back to the flat-table path (TRUNCATE ONLY, freeze unchanged).
	 */
	char relkind = '\0';

	if (args->truncate || args->freeze)
	{
		(void) pgsql_get_table_relkind(dst, args->dstQname, &relkind);
	}

	if (args->truncate)
	{
		if (!pgsql_truncate(dst, args->dstQname, relkind, args->datname))
		{
			/* errors have already been logged */
			return false;
		}
	}

	/*
	 * COPY FREEZE is only accepted by Postgres if the table was created or
	 * truncated in the current transaction. It is also rejected on
	 * partitioned tables ("cannot perform COPY FREEZE on a partitioned
	 * table"), so disable it when the target relation is partitioned.
	 */
	args->freeze &= args->truncate;

	if (args->freeze && relkind == 'p')
	{
		log_notice("disabling COPY FREEZE on partitioned target table %s",
				   args->dstQname);
		args->freeze = false;
	}

	/* make sure to log TRUNCATE before we log COPY, avoid confusion */
	if (args->datname != NULL && args->datname[0] != '\0')
	{
		log_notice("%s: %s", args->datname, args->logCommand);
	}
	else
	{
		log_notice("%s", args->logCommand);
	}

	/* SRC: COPY schema.table TO STDOUT */
	if (!pg_copy_send_query(src, args, PGRES_COPY_OUT))
	{
		return false;
	}

	/* DST: COPY schema.table FROM STDIN WITH (FREEZE) */
	if (!pg_copy_send_query(dst, args, PGRES_COPY_IN))
	{
		return false;
	}

	/* now implement the copy loop */
	char *copybuf;
	bool failedOnSrc = false;
	bool failedOnDst = false;

	/* also init and maintain copy statistics */
	stats->startTime = time(NULL);
	stats->bytesTransmitted = 0;

	for (;;)
	{
		/* handle signals */
		if (asked_to_quit || asked_to_stop || asked_to_stop_fast)
		{
			log_debug("COPY was asked to stop");
			return false;
		}

		int bufsize = PQgetCopyData(srcConn, &copybuf, 1);

		/*
		 * A result of -2 indicates that an error occurred.
		 */
		if (bufsize == -2)
		{
			failedOnSrc = true;

			pgcopy_log_error(src, NULL, "Failed to fetch data from source");
			break;
		}

		/*
		 * PQgetCopyData returns -1 to indicate that the COPY is done. Call
		 * PQgetResult to obtain the final result status of the COPY command.
		 */
		else if (bufsize == -1)
		{
			PGresult *res = PQgetResult(srcConn);

			if (PQresultStatus(res) != PGRES_COMMAND_OK)
			{
				failedOnSrc = true;

				pgcopy_log_error(src, res, "Failed to fetch data from source");
				break;
			}

			/* we're done here */
			clear_results(src);

			/* make sure to pass through and send this last COPY buffer */
		}

		/*
		 * In async mode, and no data available.
		 */
		else if (bufsize == 0)
		{
			fd_set input_mask;
			int sock = PQsocket(srcConn);

			if (sock < 0)
			{
				failedOnSrc = true;

				pgcopy_log_error(src, NULL, "invalid socket");
				break;
			}

			struct timeval timeout;
			struct timeval *timeoutptr = NULL;

			/* sleep for 10ms to wait for input on the Postgres socket */
			timeout.tv_sec = 0;
			timeout.tv_usec = 10000;
			timeoutptr = &timeout;

			FD_ZERO(&input_mask);
			FD_SET(sock, &input_mask);

			int r = select(sock + 1, &input_mask, NULL, NULL, timeoutptr);

			if (r == 0 || (r < 0 && errno == EINTR))
			{
				/*
				 * Got a timeout or signal. Continue the loop and either
				 * deliver a status packet to the server or just go back into
				 * blocking.
				 */
				continue;
			}
			else if (r < 0)
			{
				failedOnSrc = true;

				pgcopy_log_error(src, NULL, "select failed: %m");
				break;
			}

			/* there is actually data on the socket */
			if (PQconsumeInput(srcConn) == 0)
			{
				failedOnSrc = true;

				pgcopy_log_error(src, NULL, "could not receive data");
				break;
			}
		}

		/*
		 * If successful PQgetCopyData returns the row length as a result.
		 */
		else if (bufsize > 0)
		{
			stats->bytesTransmitted += bufsize;

			if (callback != NULL)
			{
				/*
				 * Allow the Copy Stats user callback to fail, still continue
				 * with the copy.
				 */
				if (!(*callback)(context, stats))
				{
					log_debug("Copy Stats Callback failed, "
							  "see above for details");
				}
			}
		}

		/*
		 * We got a COPY buffer from the source database, send it over as-is to
		 * the target database, which speaks the same COPY protocol, after all.
		 */
		if (copybuf)
		{
			int ret = PQputCopyData(dstConn, copybuf, bufsize);
			PQfreemem(copybuf);

			if (ret == -1)
			{
				failedOnDst = true;

				pgcopy_log_error(dst, NULL, "Failed to copy data to target");

				clear_results(src);

				break;
			}
		}

		/* when we've reached the end of COPY from the source, stop here */
		if (bufsize == -1)
		{
			break;
		}
	}

	/*
	 * The COPY loop is over now.
	 *
	 * Time to send end-of-data indication to the server during COPY_IN state.
	 */
	if (!failedOnDst)
	{
		char *errormsg =
			failedOnSrc ? "Failed to get data from source" : NULL;

		int res = PQputCopyEnd(dstConn, errormsg);

		if (res > 0)
		{
			PGresult *res = PQgetResult(dstConn);

			if (PQresultStatus(res) != PGRES_COMMAND_OK)
			{
				failedOnDst = true;
				pgcopy_log_error(dst, res, "Failed to copy data to target");
			}
		}

		clear_results(dst);

		if (!failedOnDst)
		{
			if (!pgsql_execute(dst, "COMMIT"))
			{
				failedOnDst = true;
			}
		}
	}

	return !failedOnSrc && !failedOnDst;
}


/*
 * pg_copy_from_stdin prepares the SQL query to open a COPY streaming to upload
 * data to a Postgres table.
 */
bool
pg_copy_from_stdin(PGSQL *pgsql, const char *qname)
{
	char sql[BUFSIZE] = { 0 };

	sformat(sql, sizeof(sql), "COPY %s FROM stdin", qname);

	char *endpoint =
		pgsql->connectionType == PGSQL_CONN_SOURCE ? "SOURCE" : "TARGET";

	log_sql("[%s %d] %s;", endpoint, PQbackendPID(pgsql->connection), sql);

	PGresult *res = PQexec(pgsql->connection, sql);

	if (PQresultStatus(res) != PGRES_COPY_IN)
	{
		pgcopy_log_error(pgsql, res, sql);

		return false;
	}

	return true;
}


/*
 * pg_copy_row_from_stdin streams a row of data at a time into the already
 * opened COPY protocol stream. Only default text mode is supported.
 *
 * The fmt string is a list of data type selectors, from the following list:
 *
 *  - 's' for a text column (string, as in %s)
 */
bool
pg_copy_row_from_stdin(PGSQL *pgsql, char *fmt, ...)
{
	va_list args;

	va_start(args, fmt);

	for (int i = 0; fmt[i] != '\0'; i++)
	{
		if (i > 0)
		{
			if (PQputCopyData(pgsql->connection, "\t", 1) == -1)
			{
				va_end(args);

				pgcopy_log_error(pgsql, NULL, "Failed to copy row from stdin");
				pgsql_finish(pgsql);

				return false;
			}
		}

		switch (fmt[i])
		{
			case 's':
			{
				char *str = va_arg(args, char *);
				int len = strlen(str);

				if (PQputCopyData(pgsql->connection, str, len) == -1)
				{
					va_end(args);

					pgcopy_log_error(pgsql, NULL, "Failed to copy row from stdin");
					pgsql_finish(pgsql);

					return false;
				}

				break;
			}

			/* at the moment we don't need to support numeric fields etc */
			default:
			{
				va_end(args);

				log_error("BUG: COPY data type %c is not supported", fmt[i]);
				pgsql_finish(pgsql);

				return false;
			}
		}
	}

	if (PQputCopyData(pgsql->connection, "\n", 1) == -1)
	{
		va_end(args);

		pgcopy_log_error(pgsql, NULL, "Failed to copy row from stdin");
		pgsql_finish(pgsql);

		return false;
	}

	va_end(args);

	return true;
}


/*
 * pg_copy_end calls PQputCopyEnd and clears pending notifications and results
 * from the connection.
 */
bool
pg_copy_end(PGSQL *pgsql)
{
	if (PQputCopyEnd(pgsql->connection, NULL) == -1)
	{
		pgcopy_log_error(pgsql, NULL, "Failed to copy row from stdin");
		pgsql_finish(pgsql);
		return false;
	}

	clear_results(pgsql);

	return true;
}


/*
 * pg_copy_send_query prepares the SQL query that opens a COPY protocol from or
 * to a Postgres instance, and checks that the server's result is as expected.
 */
static bool
pg_copy_send_query(PGSQL *pgsql, CopyArgs *args, ExecStatusType status)
{
	PQExpBuffer sql = createPQExpBuffer();

	if (status == PGRES_COPY_OUT)
	{
		/* There is no COPY TO with FREEZE */
		if (args->srcWhereClause != NULL)
		{
			appendPQExpBuffer(sql, "copy (SELECT %s FROM ONLY %s %s) ",
							  args->srcAttrList,
							  args->srcQname,
							  args->srcWhereClause);
		}
		else
		{
			appendPQExpBuffer(sql, "copy (SELECT %s FROM ONLY %s) ",
							  args->srcAttrList,
							  args->srcQname);
		}

		appendPQExpBuffer(sql, "to stdout");

		if (args->useCopyBinary)
		{
			appendPQExpBuffer(sql, " with (format binary)");
		}
	}
	else if (status == PGRES_COPY_IN)
	{
		if (args->dstAttrList != NULL && !streq(args->dstAttrList, ""))
		{
			appendPQExpBuffer(sql, "copy %s(%s) from stdin",
							  args->dstQname,
							  args->dstAttrList);
		}
		else
		{
			appendPQExpBuffer(sql, "copy %s from stdin", args->dstQname);
		}

		if (args->freeze && args->useCopyBinary)
		{
			appendPQExpBuffer(sql, " with (freeze, format binary)");
		}
		else if (args->freeze)
		{
			appendPQExpBuffer(sql, " with (freeze)");
		}
		else if (args->useCopyBinary)
		{
			appendPQExpBuffer(sql, " with (format binary)");
		}
	}
	else
	{
		log_error("BUG: pg_copy_send_query: unknown ExecStatusType %d", status);
		return false;
	}

	if (PQExpBufferBroken(sql))
	{
		log_error("Failed to create COPY query for %s: out of memory",
				  args->srcQname);
		return false;
	}

	log_sql("%s;", sql->data);

	PGresult *res = PQexec(pgsql->connection, sql->data);

	if (PQresultStatus(res) != status)
	{
		pgcopy_log_error(pgsql, res, sql->data);

		destroyPQExpBuffer(sql);
		return false;
	}

	destroyPQExpBuffer(sql);
	return true;
}


/*
 * pgcopy_log_error logs an error message when the PGresult obtained during
 * COPY is not as expected.
 */
static void
pgcopy_log_error(PGSQL *pgsql, PGresult *res, const char *context)
{
	LinesBuffer lbuf = { 0 };
	char *message = PQerrorMessage(pgsql->connection);

	if (!splitLines(&lbuf, message))
	{
		/* errors have already been logged */
		return;
	}

	if (res != NULL)
	{
		char *sqlstate = PQresultErrorField(res, PG_DIAG_SQLSTATE);
		if (sqlstate == NULL)
		{
			/* PQresultErrorField returned NULL! */
			pgsql->sqlstate[0] = '\0';  /* Set to an empty string to avoid segfault */
		}
		else
		{
			strlcpy(pgsql->sqlstate, sqlstate, sizeof(pgsql->sqlstate));
		}
	}

	char *endpoint =
		pgsql->connectionType == PGSQL_CONN_SOURCE ? "SOURCE" : "TARGET";

	/*
	 * PostgreSQL Error message might contain several lines. Log each of
	 * them as a separate ERROR line here.
	 */
	for (uint64_t lineNumber = 0; lineNumber < lbuf.count; lineNumber++)
	{
		if (lineNumber == 0 && res != NULL)
		{
			log_error("[%s %d] [%s] %s",
					  endpoint,
					  PQbackendPID(pgsql->connection),
					  pgsql->sqlstate,
					  lbuf.lines[lineNumber]);
		}
		else
		{
			log_error("[%s %d] %s",
					  endpoint,
					  PQbackendPID(pgsql->connection),
					  lbuf.lines[lineNumber]);
		}
	}

	log_error("[%s %d] Context: %s",
			  endpoint,
			  PQbackendPID(pgsql->connection),
			  context);

	if (res != NULL)
	{
		PQclear(res);
	}

	clear_results(pgsql);
	pgsql_finish(pgsql);
}


/* Context used when fetching metadata for a given sequence */
typedef struct SourceSequenceContext
{
	char sqlstate[SQLSTATE_LENGTH];
	int64_t lastValue;
	bool isCalled;
	bool parsedOk;
} SourceSequenceContext;


/*
 * pgsql_get_sequence queries the Postgres catalog object for the sequence to
 * get the last_value and is_called columns.
 *
 * The connection is expected to be opened and closed from the caller.
 */
bool
pgsql_get_sequence(PGSQL *pgsql, const char *qname,
				   int64_t *lastValue,
				   bool *isCalled)
{
	char sql[BUFSIZE] = { 0 };
	SourceSequenceContext context = { 0 };

	/* identifiers have already been escaped thanks to format('%I', ...) */
	sformat(sql, sizeof(sql), "select last_value, is_called from %s",
			qname);

	if (!pgsql_execute_with_params(pgsql, sql, 0, NULL, NULL,
								   &context, &getSequenceValue))
	{
		log_error("Failed to retrieve metadata for sequence %s",
				  qname);
		return false;
	}

	if (!context.parsedOk)
	{
		log_error("Failed to retrieve metadata for sequence %s",
				  qname);
		return false;
	}

	/* publish values */
	*lastValue = context.lastValue;
	*isCalled = context.isCalled;

	return true;
}


/*
 * getSequenceValue parses a single row of the table listing query
 * result.
 */
static void
getSequenceValue(void *ctx, PGresult *result)
{
	SourceSequenceContext *context = (SourceSequenceContext *) ctx;

	if (PQntuples(result) != 1)
	{
		log_error("Query returned %d rows, expected 1", PQntuples(result));
		context->parsedOk = false;
		return;
	}

	if (PQnfields(result) != 2)
	{
		log_error("Query returned %d columns, expected 2", PQnfields(result));
		context->parsedOk = false;
		return;
	}

	int errors = 0;

	/* 1. last_value */
	char *value = PQgetvalue(result, 0, 0);

	if (!stringToInt64(value, &(context->lastValue)))
	{
		log_error("Invalid sequence last_value \"%s\"", value);
		++errors;
	}

	/* 2. is_called */
	if (PQgetisnull(result, 0, 1))
	{
		log_error("Invalid sequence is_called value: NULL");
		++errors;
	}
	else
	{
		value = PQgetvalue(result, 0, 1);
		context->isCalled = (*value) == 't';
	}

	if (errors > 0)
	{
		context->parsedOk = false;
		return;
	}

	/* if we reach this line, then we're good. */
	context->parsedOk = true;
}


/*
 * pgsql_set_gucs sets the given GUC array in the current session attached to
 * the pgsql client.
 */
bool
pgsql_set_gucs(PGSQL *pgsql, GUC *settings)
{
	/*
	 * This only works for already opened connections set-up for multiple
	 * statements, otherwise after the SET command is done, the setting changes
	 * would be lost already.
	 */
	if (pgsql->connection == NULL)
	{
		/* open a multi-statements connection then */
		pgsql->connectionStatementType = PGSQL_CONNECTION_MULTI_STATEMENT;
	}
	else if (pgsql->connectionStatementType != PGSQL_CONNECTION_MULTI_STATEMENT)
	{
		log_error("BUG: calling pgsql_set_gucs with a "
				  "non PGSQL_CONNECTION_MULTI_STATEMENT connection");
		pgsql_finish(pgsql);
		return false;
	}

	for (int i = 0; settings[i].name != NULL; i++)
	{
		char sql[BUFSIZE] = { 0 };

		sformat(sql, sizeof(sql), "SET %s TO %s",
				settings[i].name, settings[i].value);

		if (!pgsql_execute(pgsql, sql))
		{
			return false;
		}
	}

	return true;
}


/*
 * pg_copy_large_object copies given large object found on the src database
 * into the dst database. The copy includes re-using the same OID for the large
 * objects on both sides.
 *
 * The schema dump is done with `pg_dump --no-blobs` so the large objects are
 * never created by the pre-data section of the dump: this function creates
 * the large object on the target database itself.
 *
 * When the large object already exists on the target database, the behaviour
 * depends on dropIfExists: when true the target large object is dropped and
 * created again (overwrite/update); when false the large object is entirely
 * skipped (skipped is set to true and neither its data nor its metadata are
 * copied), which saves time when resuming a previous run. An existing large
 * object that contains no data at all is not skipped though: it is dropped
 * and copied again, so that large objects pre-created empty (e.g. by
 * restoring a schema dump that was taken without --no-blobs) are not
 * mistaken for already-copied ones.
 *
 * When restoreOwner is true and rolname is a non-empty (already quoted)
 * identifier, the large object ownership is also restored on the target:
 * pgcopydb creates the large object itself via lo_create(), so the object is
 * initially owned by the connecting role.
 */
bool
pg_copy_large_object(PGSQL *src,
					 PGSQL *dst,
					 bool dropIfExists,
					 bool restoreOwner,
					 uint32_t blobOid,
					 const char *rolname,
					 bool *skipped,
					 uint64_t *bytesTransmitted)
{
	log_debug("Copying large object %u", blobOid);

	*skipped = false;

	char sql[BUFSIZE] = { 0 };

	/*
	 * 1. Drop or skip the blob on the target database.
	 *
	 *    The large objects are not part of the schema dump (--no-blobs),
	 *    so we create the target large object ourselves. When it already
	 *    exists on the target (e.g. when resuming a previous run, or when
	 *    the target database already had that OID in use), --drop-if-exists
	 *    drops it first to copy it all over again; the default is to skip
	 *    the large object entirely.
	 *
	 *    Calling lo_unlink() on a missing blob would reach
	 *    LargeObjectDrop() which calls ereport(ERROR), aborting the
	 *    transaction.  Instead, use a WHERE-filtered SELECT so that
	 *    lo_unlink() is only called when the row actually exists.  This
	 *    is the same pattern used by pg_restore's own DropLOIfExists().
	 */
	if (dropIfExists)
	{
		sformat(sql, sizeof(sql),
				"SELECT lo_unlink(oid) "
				"FROM pg_largeobject_metadata "
				"WHERE oid = %u",
				blobOid);

		if (!pgsql_execute(dst, sql))
		{
			log_error("Failed to delete large object %u", blobOid);

			pgsql_finish(src);
			pgsql_finish(dst);
			return false;
		}
	}
	else
	{
		SingleValueResultContext context = { { 0 }, PGSQL_RESULT_BOOL, false };

		sformat(sql, sizeof(sql),
				"SELECT EXISTS("
				"SELECT 1 FROM pg_largeobject_metadata WHERE oid = %u"
				")",
				blobOid);

		if (!pgsql_execute_with_params(dst, sql, 0, NULL, NULL,
									   &context, &parseSingleValueResult) ||
			!context.parsedOk)
		{
			log_error("Failed to check existence of large object %u on target",
					  blobOid);

			pgsql_finish(src);
			pgsql_finish(dst);
			return false;
		}

		if (context.boolVal)
		{
			/*
			 * An OID registered in pg_largeobject_metadata does not prove
			 * that the large object data has been copied: large objects may
			 * exist on the target with no data at all, e.g. when they were
			 * pre-created (empty) by restoring a schema dump taken without
			 * --no-blobs, as previous versions of pgcopydb did in the
			 * pre-data section with pg_dump <= 16.
			 *
			 * Only skip the large object when it does contain data; when it
			 * exists empty, drop it and copy it all over again. A large
			 * object that is empty on the source too is re-copied on every
			 * resume, which is harmless (zero bytes).
			 */
			pg_int64 size = -1;
			int dstfd = lo_open(dst->connection, blobOid, INV_READ);

			if (dstfd != -1)
			{
				size = lo_lseek64(dst->connection, dstfd, 0, SEEK_END);
				(void) lo_close(dst->connection, dstfd);
			}

			if (size != 0)
			{
				/*
				 * The target large object has data, or could not be opened
				 * for reading (e.g. insufficient privileges, size is then
				 * -1): skip it, as before.
				 */
				log_debug("Skipping large object %u, it already exists "
						  "on target",
						  blobOid);

				*skipped = true;
				return true;
			}

			log_debug("Large object %u exists on target but is empty, "
					  "copying it again",
					  blobOid);

			sformat(sql, sizeof(sql),
					"SELECT lo_unlink(oid) "
					"FROM pg_largeobject_metadata "
					"WHERE oid = %u",
					blobOid);

			if (!pgsql_execute(dst, sql))
			{
				log_error("Failed to delete empty large object %u", blobOid);

				pgsql_finish(src);
				pgsql_finish(dst);
				return false;
			}
		}
	}

	/*
	 * 2. Create the blob on the target database, re-using the same OID.
	 */
	Oid dstBlobOid = lo_create(dst->connection, blobOid);

	if (dstBlobOid != blobOid)
	{
		char context[BUFSIZE] = { 0 };

		sformat(context, sizeof(context),
				"Failed to create large object %u", blobOid);

		(void) pgcopy_log_error(dst, NULL, context);

		pgsql_finish(src);
		pgsql_finish(dst);

		return false;
	}

	/*
	 * 3. Open the blob on the source database.
	 */
	int srcfd = lo_open(src->connection, blobOid, INV_READ);

	if (srcfd == -1)
	{
		char context[BUFSIZE] = { 0 };

		sformat(context, sizeof(context),
				"Failed to open large object %u", blobOid);

		(void) pgcopy_log_error(src, NULL, context);

		pgsql_finish(src);
		pgsql_finish(dst);

		return false;
	}

	/*
	 * 4. Open the blob on the target database, it was just created.
	 */
	int dstfd = lo_open(dst->connection, blobOid, INV_WRITE);

	if (dstfd == -1)
	{
		char context[BUFSIZE] = { 0 };

		sformat(context, sizeof(context),
				"Failed to open large object %u on target", blobOid);

		(void) pgcopy_log_error(dst, NULL, context);

		lo_close(src->connection, srcfd);

		pgsql_finish(src);
		pgsql_finish(dst);

		return false;
	}

	/*
	 * 5. Read the large object content in chunks on the source
	 *    database, and write them on the target database.
	 */
	int bytesRead = 0;
	int bytesWritten = 0;

	/* allocate the transfer buffer once per large object, not per chunk */
	char *buffer = (char *) calloc(LOBBUFSIZE, sizeof(char));

	if (buffer == NULL)
	{
		char context[BUFSIZE] = { 0 };

		sformat(context, sizeof(context),
				"Out of Memory for reading large object %u", blobOid);

		(void) pgcopy_log_error(dst, NULL, context);

		lo_close(src->connection, srcfd);
		lo_close(dst->connection, dstfd);

		pgsql_finish(src);
		pgsql_finish(dst);

		return false;
	}

	do {
		bytesRead =
			lo_read(src->connection, srcfd, buffer, LOBBUFSIZE);

		if (bytesRead < 0)
		{
			char context[BUFSIZE] = { 0 };

			sformat(context, sizeof(context),
					"Failed to read large object %u", blobOid);

			(void) pgcopy_log_error(src, NULL, context);

			lo_close(src->connection, srcfd);
			lo_close(dst->connection, dstfd);

			pgsql_finish(src);
			pgsql_finish(dst);

			return false;
		}

		bytesWritten =
			lo_write(dst->connection, dstfd, buffer, (size_t) bytesRead);

		if (bytesWritten != bytesRead)
		{
			char context[BUFSIZE] = { 0 };

			sformat(context, sizeof(context),
					"Failed to write large object %u", blobOid);

			(void) pgcopy_log_error(dst, NULL, context);

			lo_close(src->connection, srcfd);
			lo_close(dst->connection, dstfd);

			pgsql_finish(src);
			pgsql_finish(dst);

			return false;
		}

		*bytesTransmitted += bytesRead;
	} while (bytesRead > 0);

	lo_close(src->connection, srcfd);
	lo_close(dst->connection, dstfd);

	/*
	 * 6. Restore the large object ownership on the target.
	 *
	 *    We created the large object above via lo_create() and it is
	 *    therefore owned by the connecting role.
	 *
	 *    rolname is already a quoted identifier (format('%I', ...) computed on
	 *    the source); an empty string means the owner could not be determined,
	 *    in which case we leave the object owned by the connecting role rather
	 *    than emit invalid SQL.
	 */
	if (restoreOwner && rolname != NULL && rolname[0] != '\0')
	{
		sformat(sql, sizeof(sql),
				"ALTER LARGE OBJECT %u OWNER TO %s",
				blobOid,
				rolname);

		if (!pgsql_execute(dst, sql))
		{
			log_error("Failed to set owner of large object %u to %s",
					  blobOid,
					  rolname);

			pgsql_finish(src);
			pgsql_finish(dst);

			return false;
		}
	}

	return true;
}


typedef struct LargeObjectMetadataContext
{
	char sqlstate[SQLSTATE_LENGTH];
	bool parsedOk;
	char *aclSQL;               /* ready-to-run REVOKE/GRANT script, or NULL */
	char *commentSQL;           /* ready-to-run COMMENT command, or NULL */
} LargeObjectMetadataContext;


/*
 * pg_copy_large_object_metadata copies the metadata of the given large object
 * (ACL and comment) from the src database to the dst database, replacing what
 * `pg_restore` would have done when the large objects were part of the
 * pre-data section of the dump. The ownership of the large object is restored
 * in pg_copy_large_object() already.
 *
 * Note that SECURITY LABEL ON LARGE OBJECT is not covered here.
 */
bool
pg_copy_large_object_metadata(PGSQL *src,
							  PGSQL *dst,
							  bool noACL,
							  bool noComments,
							  bool restoreOwner,
							  uint32_t blobOid)
{
	LargeObjectMetadataContext context = { 0 };

	/*
	 * Have the source server build ready-to-run SQL commands for the ACL and
	 * the comment of the large object, using format() with %L and regrole
	 * casts (which apply quote_ident) so that all the quoting of literals and
	 * identifiers is done server-side.
	 *
	 * When lomacl is non-NULL, first REVOKE ALL from PUBLIC to reset the ACL,
	 * then GRANT each aclexplode() entry, in the original order of the ACL
	 * array (WITH ORDINALITY) so that WITH GRANT OPTION chains are replayed
	 * in dependency order.
	 *
	 * A grant that was performed by a role other than the large object owner
	 * is replayed within SET SESSION AUTHORIZATION / RESET SESSION
	 * AUTHORIZATION, the same way a pg_dump script would, so that the
	 * grantor of every privilege is preserved on the target: a later REVOKE
	 * ... CASCADE then behaves the same on both databases. This requires the
	 * grantor role to exist on the target and the connecting role to be a
	 * superuser; a failure is handled per large object by the caller.
	 *
	 * The source owner role is only referenced when restoreOwner is true
	 * ($2): in that case the REVOKE also targets the owner, reproducing the
	 * source ACL exactly (including the case where the owner revoked some of
	 * its own default privileges), and the owner's own aclexplode() entries
	 * are granted back. With --no-owner the target large object is owned by
	 * the connecting role and the source owner role might not even exist on
	 * the target database, so the generated commands must not name it.
	 */
	char *sql =
		"select case when m.lomacl is null then null "
		"            else pg_catalog.format("
		"                   'REVOKE ALL ON LARGE OBJECT %s FROM PUBLIC%s;', "
		"                   m.oid, "
		"                   case when $2 "
		"                        then ', ' || m.lomowner"
		"                                     ::pg_catalog.regrole"
		"                                     ::pg_catalog.text "
		"                        else '' "
		"                    end) "
		"              || coalesce("
		"                   (select pg_catalog.string_agg("
		"                             case when a.grantor <> 0 "
		"                                  and a.grantor <> m.lomowner "
		"                                  then pg_catalog.format("
		"                                         E'SET SESSION AUTHORIZATION %s;\\n', "
		"                                         a.grantor"
		"                                         ::pg_catalog.regrole"
		"                                         ::pg_catalog.text) "
		"                                  else '' "
		"                              end "
		"                             || pg_catalog.format("
		"                                  'GRANT %s ON LARGE OBJECT %s TO %s%s;', "
		"                                  a.privilege_type, "
		"                                  m.oid, "
		"                                  case when a.grantee = 0 then 'PUBLIC' "
		"                                       else a.grantee"
		"                                            ::pg_catalog.regrole"
		"                                            ::pg_catalog.text "
		"                                   end, "
		"                                  case when a.is_grantable "
		"                                       then ' WITH GRANT OPTION' "
		"                                       else '' "
		"                                   end) "
		"                             || case when a.grantor <> 0 "
		"                                     and a.grantor <> m.lomowner "
		"                                     then E'\\nRESET SESSION AUTHORIZATION;' "
		"                                     else '' "
		"                                 end, "
		"                             E'\\n' order by a.ord) "
		"                      from pg_catalog.aclexplode(m.lomacl) "
		"                           with ordinality "
		"                           as a(grantor, grantee, "
		"                                privilege_type, is_grantable, ord) "
		"                     where $2 or a.grantee <> m.lomowner), "
		"                   '') "
		"        end as acl_sql, "

		"       case when d.description is null then null "
		"            else pg_catalog.format("
		"                   'COMMENT ON LARGE OBJECT %s IS %L;', "
		"                   m.oid, d.description) "
		"        end as comment_sql "

		"  from pg_largeobject_metadata m "
		"       left join pg_catalog.pg_description d "
		"              on d.classoid = "
		"                 'pg_catalog.pg_largeobject'::pg_catalog.regclass "
		"             and d.objoid = m.oid "
		" where m.oid = $1";

	IntString blobOidString = intToString(blobOid);

	int paramCount = 2;
	const Oid paramTypes[2] = { OIDOID, BOOLOID };
	const char *paramValues[2] = {
		blobOidString.strValue,
		restoreOwner ? "t" : "f"
	};

	if (!pgsql_execute_with_params(src, sql,
								   paramCount, paramTypes, paramValues,
								   &context, &parseLargeObjectMetadata))
	{
		log_error("Failed to fetch metadata for large object %u", blobOid);

		free(context.aclSQL);
		free(context.commentSQL);
		return false;
	}

	if (!context.parsedOk)
	{
		log_error("Failed to fetch metadata for large object %u, "
				  "see above for details",
				  blobOid);

		free(context.aclSQL);
		free(context.commentSQL);
		return false;
	}

	PQExpBuffer commands = createPQExpBuffer();

	if (commands == NULL)
	{
		log_error("Failed to allocate a PQExpBuffer for large object metadata");

		free(context.aclSQL);
		free(context.commentSQL);
		return false;
	}

	if (!noACL && context.aclSQL != NULL)
	{
		appendPQExpBuffer(commands, "%s\n", context.aclSQL);
	}

	if (!noComments && context.commentSQL != NULL)
	{
		appendPQExpBuffer(commands, "%s\n", context.commentSQL);
	}

	/* the commands have been copied into the PQExpBuffer already */
	free(context.aclSQL);
	free(context.commentSQL);

	if (PQExpBufferBroken(commands))
	{
		log_error("Failed to build metadata commands for large object %u: "
				  "out of memory",
				  blobOid);
		destroyPQExpBuffer(commands);
		return false;
	}

	/* most large objects have no metadata of their own: nothing to run */
	bool success = true;

	if (commands->len > 0)
	{
		success = pgsql_execute(dst, commands->data);

		if (!success)
		{
			log_error("Failed to copy metadata for large object %u, "
					  "see above for details",
					  blobOid);
		}
	}

	destroyPQExpBuffer(commands);

	return success;
}


/*
 * parseLargeObjectMetadata parses the result of the large object metadata
 * query: a single row with the pre-built ACL and COMMENT SQL commands, both
 * of which might be NULL.
 */
static void
parseLargeObjectMetadata(void *ctx, PGresult *result)
{
	LargeObjectMetadataContext *context = (LargeObjectMetadataContext *) ctx;

	if (PQntuples(result) != 1)
	{
		log_error("Query returned %d rows, expected 1", PQntuples(result));
		context->parsedOk = false;
		return;
	}

	if (PQnfields(result) != 2)
	{
		log_error("Query returned %d columns, expected 2", PQnfields(result));
		context->parsedOk = false;
		return;
	}

	context->aclSQL =
		PQgetisnull(result, 0, 0) ? NULL : strdup(PQgetvalue(result, 0, 0));

	context->commentSQL =
		PQgetisnull(result, 0, 1) ? NULL : strdup(PQgetvalue(result, 0, 1));

	if ((!PQgetisnull(result, 0, 0) && context->aclSQL == NULL) ||
		(!PQgetisnull(result, 0, 1) && context->commentSQL == NULL))
	{
		log_error("Failed to allocate memory for large object metadata");
		context->parsedOk = false;
		return;
	}

	context->parsedOk = true;
}


/*
 * build_lo_oid_array builds a Postgres array literal ("{1,2,3}") with the OIDs
 * of the large objects whose status matches wanted, or all of them when status
 * is NULL. The returned string is malloc'ed, the caller is responsible for
 * calling free().
 */
static char *
build_lo_oid_array(int count, uint32_t *oids,
				   LargeObjectBatchStatus *status,
				   LargeObjectBatchStatus wanted)
{
	/* an uint32_t prints in at most 10 chars, plus a separator */
	size_t size = count * 11 + 3;
	char *array = (char *) calloc(size, sizeof(char));

	if (array == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		return NULL;
	}

	char *ptr = array;
	char *end = array + size;

	*ptr++ = '{';

	bool first = true;

	for (int i = 0; i < count; i++)
	{
		if (status != NULL && status[i] != wanted)
		{
			continue;
		}

		ptr += sformat(ptr, end - ptr, "%s%u", first ? "" : ",", oids[i]);
		first = false;
	}

	*ptr++ = '}';
	*ptr = '\0';

	return array;
}


/*
 * pg_drop_large_objects drops the given large objects on the target database
 * when they exist, in a single round-trip, the same way DropLOIfExists() does
 * in pg_restore (a WHERE-filtered SELECT so that lo_unlink() is only called on
 * rows that actually exist).
 */
bool
pg_drop_large_objects(PGSQL *dst, int count, uint32_t *oids)
{
	char *array = build_lo_oid_array(count, oids, NULL, LO_BATCH_SKIP);

	if (array == NULL)
	{
		/* errors have already been logged */
		return false;
	}

	char *sql =
		"SELECT lo_unlink(oid) "
		"FROM pg_largeobject_metadata "
		"WHERE oid = ANY($1::oid[])";

	const Oid paramTypes[1] = { 0 };
	const char *paramValues[1] = { array };

	if (!pgsql_execute_with_params(dst, sql, 1, paramTypes, paramValues,
								   NULL, NULL))
	{
		log_error("Failed to drop a batch of %d large objects", count);
		free(array);
		return false;
	}

	free(array);
	return true;
}


typedef struct ExistingLargeObjectsContext
{
	char sqlstate[SQLSTATE_LENGTH];
	bool parsedOk;
	int count;
	uint32_t *oids;
	bool *exists;
} ExistingLargeObjectsContext;


/*
 * parseExistingLargeObjects parses the result of the batched large object
 * existence query: one row per large object OID that already exists on the
 * target database.
 */
static void
parseExistingLargeObjects(void *ctx, PGresult *result)
{
	ExistingLargeObjectsContext *context = (ExistingLargeObjectsContext *) ctx;

	int rows = PQntuples(result);

	for (int r = 0; r < rows; r++)
	{
		uint32_t oid = strtoul(PQgetvalue(result, r, 0), NULL, 10);

		for (int i = 0; i < context->count; i++)
		{
			if (context->oids[i] == oid)
			{
				context->exists[i] = true;
				break;
			}
		}
	}

	context->parsedOk = true;
}


/*
 * pg_large_object_list_existing checks which of the given large objects
 * already exist on the target database, in a single round-trip. The exists
 * array must be allocated (and zeroed) by the caller.
 */
bool
pg_large_object_list_existing(PGSQL *dst,
							  int count,
							  uint32_t *oids,
							  bool *exists)
{
	char *array = build_lo_oid_array(count, oids, NULL, LO_BATCH_SKIP);

	if (array == NULL)
	{
		/* errors have already been logged */
		return false;
	}

	ExistingLargeObjectsContext context = {
		.parsedOk = false,
		.count = count,
		.oids = oids,
		.exists = exists
	};

	char *sql =
		"SELECT m.oid::text "
		"FROM pg_largeobject_metadata m "
		"WHERE m.oid = ANY($1::oid[])";

	const Oid paramTypes[1] = { 0 };
	const char *paramValues[1] = { array };

	if (!pgsql_execute_with_params(dst, sql, 1, paramTypes, paramValues,
								   &context, &parseExistingLargeObjects) ||
		!context.parsedOk)
	{
		log_error("Failed to list existing large objects on the target");
		free(array);
		return false;
	}

	free(array);
	return true;
}


/*
 * pg_copy_large_object_batch copies the large objects marked LO_BATCH_TRY in
 * the status array from the src database to the dst database, minimizing
 * client/server round-trips:
 *
 * - a single query on the source database fetches the data of the whole batch
 *   in binary format (capped at LOBATCHMAXSIZE + 1 bytes per large object),
 *   protected by a savepoint so that a failure does not abort the snapshot
 *   transaction held on the source connection,
 *
 * - the target side writes (lo_from_bytea to create each large object with
 *   its data in one server-side call, and ALTER LARGE OBJECT OWNER when the
 *   owner differs from the connecting role) are sent in a libpq pipeline
 *   with a single sync point: the whole batch forms one implicit transaction
 *   on the target, and any failure rolls it back entirely, in which case
 *   every large object of the batch is retried by the per-object code path.
 *
 * On return the status array is updated per large object: LO_BATCH_DONE when
 * copied, LO_BATCH_TOO_LARGE when the payload is larger than LOBATCHMAXSIZE
 * (the caller then uses the streaming pg_copy_large_object code path), and
 * LO_BATCH_FAILED when the write failed or was rolled back (the caller then
 * retries with the per-object code path, which reports precise errors).
 *
 * The function only returns false on connection-level errors: per-object
 * failures are reported through the status array.
 */
bool
pg_copy_large_object_batch(PGSQL *src,
						   PGSQL *dst,
						   bool restoreOwner,
						   int count,
						   uint32_t *oids,
						   const char **rolnames,
						   LargeObjectBatchStatus *status,
						   uint64_t *bytesTransmitted)
{
	if (count < 0 || count > LOBATCHSIZE)
	{
		log_error("BUG: pg_copy_large_object_batch called with count %d",
				  count);
		return false;
	}

	int tried = 0;

	/* map source query rows back to their batch item index */
	int rowToItem[LOBATCHSIZE] = { 0 };

	for (int i = 0; i < count; i++)
	{
		if (status[i] == LO_BATCH_TRY)
		{
			rowToItem[tried++] = i;
		}
	}

	if (tried == 0)
	{
		return true;
	}

#if !defined(LIBPQ_HAS_PIPELINING) || !LIBPQ_HAS_PIPELINING

	/*
	 * Without libpq pipelining (available since libpq 14), route the whole
	 * batch to the per-object code path.
	 */
	static bool warned = false;

	if (!warned)
	{
		log_warn("Skipping the batched Large Objects copy optimisation "
				 "because pgcopydb was built with libpq " PG_MAJORVERSION
				 ", pipeline mode is available since libpq 14");

		warned = true;
	}

	for (int t = 0; t < tried; t++)
	{
		status[rowToItem[t]] = LO_BATCH_FAILED;
	}

	return true;

#else

	/*
	 * The rest of the function uses the raw libpq API: make sure both
	 * connections are open (the pgcopydb wrapper opens them lazily).
	 */
	if (pgsql_open_connection(src) == NULL ||
		pgsql_open_connection(dst) == NULL)
	{
		/* errors have already been logged */
		return false;
	}

	char *array = build_lo_oid_array(count, oids, status, LO_BATCH_TRY);

	if (array == NULL)
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * 1. Fetch the data of the whole batch from the source database in a
	 *    single query, using the binary result format (no bytea text
	 *    encoding: half the memory and wire volume of the hex form). The
	 *    fetch is capped at LOBATCHMAXSIZE + 1 bytes: a large object for
	 *    which we receive more than LOBATCHMAXSIZE bytes is handled by the
	 *    streaming code path.
	 *
	 *    The source connection holds the snapshot transaction for the whole
	 *    life of the worker: protect the batched read with a savepoint so
	 *    that a failure (e.g. a large object removed from the source since
	 *    the catalog scan) does not abort that transaction, and the
	 *    per-object fallback can still run.
	 */
	if (!pgsql_execute(src, "SAVEPOINT lo_batch_read"))
	{
		/* errors have already been logged */
		free(array);
		return false;
	}

	char readSql[BUFSIZE] = { 0 };

	sformat(readSql, sizeof(readSql),
			"SELECT lo_get(u.oid, 0, %d) "
			"FROM unnest($1::oid[]) WITH ORDINALITY AS u(oid, ord) "
			"ORDER BY u.ord",
			LOBATCHMAXSIZE + 1);

	const char *readParams[1] = { array };

	PGresult *readRes = PQexecParams(src->connection, readSql,
									 1, NULL, readParams, NULL, NULL,
									 1 /* binary results */);

	free(array);

	if (PQresultStatus(readRes) != PGRES_TUPLES_OK)
	{
		/*
		 * The whole batched read failed: roll back to the savepoint to keep
		 * the snapshot transaction usable, and fall back to the per-object
		 * code path, which reports precise errors.
		 */
		(void) pgcopy_log_error(src, readRes,
								"Failed to read a batch of large objects, "
								"falling back to per-object copy");
		PQclear(readRes);
		clear_results(src);

		if (!pgsql_execute(src, "ROLLBACK TO SAVEPOINT lo_batch_read") ||
			!pgsql_execute(src, "RELEASE SAVEPOINT lo_batch_read"))
		{
			/* errors have already been logged */
			return false;
		}

		for (int t = 0; t < tried; t++)
		{
			status[rowToItem[t]] = LO_BATCH_FAILED;
		}

		return true;
	}

	if (!pgsql_execute(src, "RELEASE SAVEPOINT lo_batch_read"))
	{
		/* errors have already been logged */
		PQclear(readRes);
		return false;
	}

	if (PQntuples(readRes) != tried)
	{
		log_error("BUG: batched large object read returned %d rows, "
				  "expected %d",
				  PQntuples(readRes), tried);
		PQclear(readRes);
		return false;
	}

	/*
	 * 2. Send the target side writes in a libpq pipeline.
	 */
	PGconn *conn = dst->connection;

	if (PQenterPipelineMode(conn) != 1)
	{
		(void) pgcopy_log_error(dst, NULL, "Failed to enter pipeline mode");
		PQclear(readRes);
		return false;
	}

	/*
	 * lo_from_bytea() creates each large object owned by the connecting
	 * role: skip the ALTER LARGE OBJECT OWNER command when the owner already
	 * is the connecting role. rolname comes quoted (format('%I', ...)) from
	 * the source, so compare against both the raw and the plainly-quoted
	 * spelling of the connection user; an exotic role name that matches
	 * neither only costs a redundant ALTER.
	 */
	const char *connUser = PQuser(conn);
	char quotedConnUser[BUFSIZE] = { 0 };

	sformat(quotedConnUser, sizeof(quotedConnUser), "\"%s\"",
			connUser == NULL ? "" : connUser);

	/* at most one lo_from_bytea and one ALTER per large object */
	int sendItem[2 * LOBATCHSIZE] = { 0 };
	uint64_t itemBytes[LOBATCHSIZE] = { 0 };
	int sends = 0;

	for (int t = 0; t < tried; t++)
	{
		int i = rowToItem[t];
		int rawLen = PQgetlength(readRes, t, 0);

		if (PQgetisnull(readRes, t, 0))
		{
			/* lo_get() never returns NULL, be defensive */
			status[i] = LO_BATCH_FAILED;
			continue;
		}

		if (rawLen > LOBATCHMAXSIZE)
		{
			status[i] = LO_BATCH_TOO_LARGE;
			continue;
		}

		char oidString[INTSTRING_MAX_DIGITS] = { 0 };

		sformat(oidString, sizeof(oidString), "%u", oids[i]);

		const char *writeParams[2] = { oidString, PQgetvalue(readRes, t, 0) };
		const int writeLengths[2] = { 0, rawLen };
		const int writeFormats[2] = { 0, 1 /* binary bytea */ };

		char *writeSql = "SELECT lo_from_bytea($1::oid, $2::bytea)";

		if (PQsendQueryParams(conn, writeSql,
							  2, NULL,
							  writeParams, writeLengths, writeFormats,
							  0) != 1)
		{
			(void) pgcopy_log_error(dst, NULL,
									"Failed to send large object batch write");
			PQclear(readRes);
			return false;
		}

		sendItem[sends++] = i;

		bool ownerIsConnUser =
			connUser != NULL &&
			rolnames[i] != NULL &&
			(streq(rolnames[i], connUser) ||
			 streq(rolnames[i], quotedConnUser));

		if (restoreOwner &&
			rolnames[i] != NULL && rolnames[i][0] != '\0' &&
			!ownerIsConnUser)
		{
			char alterSql[BUFSIZE] = { 0 };

			sformat(alterSql, sizeof(alterSql),
					"ALTER LARGE OBJECT %u OWNER TO %s",
					oids[i],
					rolnames[i]);

			if (PQsendQueryParams(conn, alterSql,
								  0, NULL, NULL, NULL, NULL, 0) != 1)
			{
				(void) pgcopy_log_error(dst, NULL,
										"Failed to send large object owner");
				PQclear(readRes);
				return false;
			}

			sendItem[sends++] = i;
		}

		status[i] = LO_BATCH_DONE;
		itemBytes[i] = rawLen;
	}

	/*
	 * A single sync point for the whole batch: the batch forms one implicit
	 * transaction on the target, and a single flush of the outbound buffer.
	 * On any failure the implicit transaction is rolled back entirely and
	 * every large object of the batch is retried by the per-object path.
	 */
	if (sends > 0 && PQpipelineSync(conn) != 1)
	{
		(void) pgcopy_log_error(dst, NULL, "Failed to sync the pipeline");
		PQclear(readRes);
		return false;
	}

	PQclear(readRes);

	/*
	 * 3. Drain the pipeline results: for every statement sent, a PGresult
	 *    followed by a NULL sentinel, then a single PGRES_PIPELINE_SYNC
	 *    result for the batch.
	 */
	int drained = 0;
	bool syncSeen = sends == 0;
	bool anyFailed = false;

	while (!syncSeen)
	{
		if (asked_to_stop || asked_to_stop_fast || asked_to_quit)
		{
			log_error("Large objects pipeline drain was interrupted");

			clear_results(dst);
			pgsql_finish(dst);

			return false;
		}

		PGresult *res = PQgetResult(conn);

		if (res == NULL)
		{
			/* NULL sentinel between statement results */
			if (PQstatus(conn) == CONNECTION_BAD)
			{
				(void) pgcopy_log_error(dst, NULL,
										"Connection lost while draining "
										"a large objects pipeline");
				return false;
			}

			continue;
		}

		ExecStatusType resultStatus = PQresultStatus(res);

		if (resultStatus == PGRES_PIPELINE_SYNC)
		{
			syncSeen = true;
			PQclear(res);
			continue;
		}

		if (drained >= sends)
		{
			log_error("BUG: pipeline returned more results than statements");
			PQclear(res);
			return false;
		}

		int i = sendItem[drained++];

		if (resultStatus == PGRES_TUPLES_OK ||
			resultStatus == PGRES_COMMAND_OK)
		{
			/* keep LO_BATCH_DONE */
		}
		else if (resultStatus == PGRES_PIPELINE_ABORTED)
		{
			status[i] = LO_BATCH_FAILED;
			anyFailed = true;
		}
		else
		{
			(void) pgcopy_log_error(dst, res,
									"Failed to write a large object "
									"in a batch, retrying the whole batch");
			status[i] = LO_BATCH_FAILED;
			anyFailed = true;
		}

		PQclear(res);
	}

	if (PQexitPipelineMode(conn) != 1)
	{
		(void) pgcopy_log_error(dst, NULL, "Failed to exit pipeline mode");
		return false;
	}

	/*
	 * The whole batch runs as a single implicit transaction on the target:
	 * any failure rolled back every write of the batch, including the ones
	 * that had succeeded before the failing statement. Mark them all as
	 * failed so that the caller retries each of them with the per-object
	 * code path.
	 */
	if (anyFailed)
	{
		for (int t = 0; t < tried; t++)
		{
			int i = rowToItem[t];

			if (status[i] == LO_BATCH_DONE)
			{
				status[i] = LO_BATCH_FAILED;
			}
		}
	}

	for (int t = 0; t < tried; t++)
	{
		int i = rowToItem[t];

		if (status[i] == LO_BATCH_DONE)
		{
			*bytesTransmitted += itemBytes[i];
		}
	}

	return true;

#endif /* LIBPQ_HAS_PIPELINING */
}


/*
 * pgsql_init_stream initializes the logical decoding streaming client with the
 * given parameters.
 */
bool
pgsql_init_stream(LogicalStreamClient *client,
				  const char *pguri,
				  const char *cdcPathDir,
				  StreamOutputPlugin plugin,
				  const char *slotName,
				  XLogRecPtr startpos,
				  XLogRecPtr endpos)
{
	PGSQL *pgsql = &(client->pgsql);

	if (!pgsql_init(pgsql, (char *) pguri, PGSQL_CONN_SOURCE))
	{
		/* errors have already been logged */
		return false;
	}

	/* we're going to send several replication commands */
	pgsql->connectionStatementType = PGSQL_CONNECTION_MULTI_STATEMENT;

	strlcpy(client->cdcPathDir, cdcPathDir, sizeof(client->cdcPathDir));

	client->plugin = plugin;

	strlcpy(client->slotName, slotName, sizeof(client->slotName));

	client->startpos = startpos;
	client->endpos = endpos;

	client->fsync_interval = 10 * 1000;          /* 10 sec = default */
	client->standby_message_timeout = 10 * 1000; /* 10 sec = default */

	client->current.written_lsn = startpos;
	client->current.flushed_lsn = startpos;
	client->current.applied_lsn = InvalidXLogRecPtr;

	client->feedback.written_lsn = startpos;
	client->feedback.flushed_lsn = startpos;
	client->feedback.applied_lsn = InvalidXLogRecPtr;

	return true;
}


/*
 * OutputPluginFromString returns an enum value from its string representation.
 */
StreamOutputPlugin
OutputPluginFromString(char *plugin)
{
	if (strcmp(plugin, "test_decoding") == 0)
	{
		return STREAM_PLUGIN_TEST_DECODING;
	}
	else if (strcmp(plugin, "wal2json") == 0)
	{
		return STREAM_PLUGIN_WAL2JSON;
	}
	else if (strcmp(plugin, "pgoutput") == 0)
	{
		return STREAM_PLUGIN_PGOUTPUT;
	}

	return STREAM_PLUGIN_UNKNOWN;
}


/*
 * OutputPluginToString converts a StreamOutputPlugin enum to string.
 */
char *
OutputPluginToString(StreamOutputPlugin plugin)
{
	switch (plugin)
	{
		case STREAM_PLUGIN_UNKNOWN:
		{
			return "unknon output plugin";
		}

		case STREAM_PLUGIN_TEST_DECODING:
		{
			return "test_decoding";
		}

		case STREAM_PLUGIN_WAL2JSON:
		{
			return "wal2json";
		}

		case STREAM_PLUGIN_PGOUTPUT:
		{
			return "pgoutput";
		}

		default:
		{
			log_error("Unknown logical decoding output plugin %d", plugin);
			return NULL;
		}
	}

	return NULL;
}


/*
 * GUC settings applied to the replication connection before issuing
 * CREATE_REPLICATION_SLOT, so that server-level timeouts (most importantly
 * idle_in_transaction_session_timeout) do not abort slot creation.
 *
 * Only applied on PG10+: PG9.6's walsender does not accept SET commands at
 * all, so we skip this step for older servers.
 */
static GUC replicationSlotSettings[] = {
	{ "statement_timeout", "0" },
	{ "idle_in_transaction_session_timeout", "0" },
	{ NULL, NULL }
};


/*
 * Send the CREATE_REPLICATION_SLOT logical replication command.
 *
 * This is a Postgres 9.6 compatibility function.
 *
 * There is a deadlock situation when calling
 * pg_create_logical_replication_slot() within a transaction that uses an
 * already exported snapshot in Postgres 9.6.
 *
 * So when the source server is running 9.6 we need to export the snapshot from
 * the logical replication command CREATE_REPLICATION_SLOT,
 */
bool
pgsql_create_logical_replication_slot(LogicalStreamClient *client,
									  ReplicationSlot *slot)
{
	PGSQL *pgsql = &(client->pgsql);

	/* Initiate the replication stream at specified location */
	char query[BUFSIZE] = { 0 };

	sformat(query, sizeof(query),
			"CREATE_REPLICATION_SLOT \"%s\" LOGICAL \"%s\"",
			client->slotName,
			OutputPluginToString(client->plugin));

	if (!pgsql_open_connection(pgsql))
	{
		/* errors have already been logged */
		return false;
	}

	/* fetch the source timeline */
	if (!pgsql_identify_system(pgsql, &(client->system), client->cdcPathDir))
	{
		/* errors have already been logged */
		return false;
	}

	/*
	 * Set GUCs to clear any restrictive server-level timeouts before the slot
	 * command.  PG9.6's walsender does not accept SET commands on replication
	 * connections; support was added in PG10, so skip this step on older
	 * servers.  PQserverVersion() reads the version from the connection struct
	 * (no SQL query), so it is safe to call on a replication connection.
	 */
	if (PQserverVersion(pgsql->connection) >= 100000)
	{
		if (!pgsql_set_gucs(pgsql, replicationSlotSettings))
		{
			log_fatal("Failed to set our GUC settings on the source connection, "
					  "see above for details");
			return false;
		}
	}

	/*
	 * Postgres 17 added the FAILOVER option to CREATE_REPLICATION_SLOT, so
	 * that the slot is copied to the physical standbys (see
	 * sync_replication_slots) and survives a promotion. The option is only
	 * available in the parenthesized syntax, which Postgres 15 introduced;
	 * the snapshot is exported by default.
	 */
	if (slot->failover)
	{
		if (PQserverVersion(pgsql->connection) < 170000)
		{
			log_error("Failed to create replication slot \"%s\" with "
					  "--enable-failover: the source server is Postgres %d "
					  "and failover slots need Postgres 17 or later",
					  client->slotName,
					  PQserverVersion(pgsql->connection) / 10000);
			pgsql_finish(pgsql);
			return false;
		}

		sformat(query, sizeof(query),
				"CREATE_REPLICATION_SLOT \"%s\" LOGICAL \"%s\" (FAILOVER true)",
				client->slotName,
				OutputPluginToString(client->plugin));
	}

	PGresult *result = PQexec(pgsql->connection, query);

	if (PQresultStatus(result) != PGRES_TUPLES_OK)
	{
		log_error("Failed to send CREATE_REPLICATION_SLOT command:");

		(void) pgcopy_log_error(pgsql, result, query);

		return false;
	}

	int nTuples = PQntuples(result);

	if (nTuples != 1)
	{
		log_error("Logical replication command CREATE_REPLICATION_SLOT "
				  "returned %d rows, expected 1",
				  nTuples);
		pgsql_finish(pgsql);
		return false;
	}

	if (PQnfields(result) != 4)
	{
		log_error("Logical replication command CREATE_REPLICATION_SLOT "
				  "returned %d columns, expected 4",
				  PQnfields(result));
		pgsql_finish(pgsql);
		return false;
	}

	/* 1. slot_name */
	char *value = PQgetvalue(result, 0, 0);

	if (strcmp(value, client->slotName) != 0)
	{
		log_error("Logical replication command CREATE_REPLICATION_SLOT "
				  "returned slot_name \"%s\", expected \"%s\"",
				  value,
				  client->slotName);
		pgsql_finish(pgsql);
		return false;
	}

	strlcpy(value, slot->slotName, sizeof(slot->slotName));

	/* 2. consistent_point */
	value = PQgetvalue(result, 0, 1);

	if (!parseLSN(value, &(slot->lsn)))
	{
		log_error("Failed to parse consistent_point LSN \"%s\" returned by "
				  " logical replication command CREATE_REPLICATION_SLOT",
				  value);
		pgsql_finish(pgsql);
		return false;
	}

	/* 3. snapshot_name */
	if (PQgetisnull(result, 0, 2))
	{
		log_error("Logical replication command CREATE_REPLICATION_SLOT "
				  "returned snapshot_name NULL");
		pgsql_finish(pgsql);
		return false;
	}
	else
	{
		value = PQgetvalue(result, 0, 2);
		int length = strlcpy(slot->snapshot, value, sizeof(slot->snapshot));

		if (length >= sizeof(slot->snapshot))
		{
			log_error("Snapshot \"%s\" is %d bytes long, the maximum is %zu",
					  value, length, sizeof(slot->snapshot) - 1);
			pgsql_finish(pgsql);
			return false;
		}
	}

	/* 4. output_plugin */
	if (PQgetisnull(result, 0, 3))
	{
		log_error("Logical replication command CREATE_REPLICATION_SLOT "
				  "returned output_plugin is NULL, expected \"%s\"",
				  OutputPluginToString(client->plugin));
		pgsql_finish(pgsql);
		return false;
	}
	else
	{
		value = PQgetvalue(result, 0, 3);

		if (OutputPluginFromString(value) != client->plugin)
		{
			log_error("Logical replication command CREATE_REPLICATION_SLOT "
					  "returned output_plugin \"%s\", expected \"%s\"",
					  value,
					  OutputPluginToString(client->plugin));
			pgsql_finish(pgsql);
			return false;
		}

		slot->plugin = client->plugin;
	}

	log_info("Created logical replication slot \"%s\" with plugin \"%s\"%s "
			 "at %X/%X and exported snapshot %s",
			 slot->slotName,
			 OutputPluginToString(slot->plugin),
			 slot->failover ? " (failover)" : "",
			 LSN_FORMAT_ARGS(slot->lsn),
			 slot->snapshot);

	return true;
}


/*
 * Convert a Postgres TimestampTz value to an ISO date time string.
 */
bool
pgsql_timestamptz_to_string(TimestampTz ts, char *str, size_t size)
{
	/* Postgres Epoch is 2000-01-01, Unix Epoch usually is 1970-01-01 */
	static time_t pgepoch = 0;

	if (pgepoch == 0)
	{
		char *pgepoch_str = "2000-01-01";
		struct tm pgepochtm = { 0 };

		if (strptime(pgepoch_str, "%Y-%m-%d", &pgepochtm) == NULL)
		{
			log_error("Failed to parse Postgres epoch \"%s\": %m", pgepoch_str);
			return false;
		}

		pgepoch = mktime(&pgepochtm);

		if (pgepoch == (time_t) -1)
		{
			log_error("Failed to compute Postgres epoch: %m");
			return false;
		}

		log_trace("pgsql_timestamptz_to_string: pgepoch == %lld",
				  (long long) pgepoch);
	}

	/*
	 * Postgres Timestamps are stored as int64 values with units of
	 * microseconds. time_t are the number of seconds since the Epoch.
	 */
	time_t ts_secs = (time_t) (ts / 1000000);
	uint64_t ts_us = ts - (((uint64_t) ts_secs) * 1000000);

	time_t t = ts_secs + pgepoch;
	struct tm lt = { 0 };

	if (localtime_r(&t, &lt) == NULL)
	{
		log_error("Failed to format timestamptz value %lld: %m", (long long) ts);
		return false;
	}

	char tmpl[BUFSIZE] = { 0 };
	strftime(tmpl, sizeof(tmpl), "%Y-%m-%d %H:%M:%S.%%d%z", &lt);

	/* add our microseconds back to the formatted string */
	sformat(str, size, tmpl, (long long) ts_us);

	return true;
}


/*
 * Send the START_REPLICATION logical replication command.
 */
bool
pgsql_start_replication(LogicalStreamClient *client)
{
	PGSQL *pgsql = &(client->pgsql);

	/*
	 * Start the replication, build the START_REPLICATION query.
	 */
	log_sql("starting log streaming at %X/%X (slot %s)",
			LSN_FORMAT_ARGS(client->startpos),
			client->slotName);

	/* Initiate the replication stream at specified location */
	PQExpBuffer query = createPQExpBuffer();

	appendPQExpBuffer(query, "START_REPLICATION SLOT \"%s\" LOGICAL %X/%X",
					  client->slotName, LSN_FORMAT_ARGS(client->startpos));

	/* print options if there are any */
	if (client->pluginOptions.count > 0)
	{
		appendPQExpBufferStr(query, " (");
	}

	for (int i = 0; i < client->pluginOptions.count; i++)
	{
		/* separator */
		if (i > 0)
		{
			appendPQExpBufferStr(query, ", ");
		}

		/* write option name */
		appendPQExpBuffer(query, "\"%s\"", client->pluginOptions.keywords[i]);

		/* write option value if specified */
		if (client->pluginOptions.values[i] != NULL)
		{
			appendPQExpBuffer(query, " '%s'", client->pluginOptions.values[i]);
		}
	}

	if (client->pluginOptions.count > 0)
	{
		appendPQExpBufferChar(query, ')');
	}

	if (!pgsql_open_connection(pgsql))
	{
		/* errors have already been logged */
		destroyPQExpBuffer(query);
		return false;
	}

	/* fetch the source timeline */
	if (!pgsql_identify_system(pgsql, &(client->system), client->cdcPathDir))
	{
		/* errors have already been logged */
		destroyPQExpBuffer(query);
		return false;
	}

	log_sql("%s", query->data);

	PGresult *res = PQexec(pgsql->connection, query->data);

	if (PQresultStatus(res) != PGRES_COPY_BOTH)
	{
		log_error("Failed to send replication command:");

		(void) pgcopy_log_error(pgsql, res, query->data);

		destroyPQExpBuffer(query);

		return false;
	}

	log_sql("streaming initiated");

	destroyPQExpBuffer(query);

	return true;
}


/*
 * pgsql_stream_logical streams replication information from the given
 * pre-established source connection.
 *
 * From postgres/src/bin/pg_basebackup/pg_recvlogical.c
 */
bool
pgsql_stream_logical(LogicalStreamClient *client, LogicalStreamContext *context)
{
	PGSQL *pgsql = &(client->pgsql);
	PGconn *conn = client->pgsql.connection;

	PGresult *res = NULL;
	char *copybuf = NULL;

	bool time_to_abort = false;

	client->last_fsync = -1;
	client->last_status = -1;

	context->plugin = client->plugin;

	context->timeline = client->system.timeline;
	context->tracking = &(client->current);

	client->now = feGetCurrentTimestamp();

	while (!time_to_abort)
	{
		int r;
		int hdr_len;
		XLogRecPtr cur_record_lsn = InvalidXLogRecPtr;

		/*
		 * When receiving a signal to stop operations, cleanly terminate the
		 * streaming connection, flushing the current position on the way out.
		 */
		if (asked_to_stop || asked_to_stop_fast || asked_to_quit)
		{
			if (!flushAndSendFeedback(client, context))
			{
				goto error;
			}

			prepareToTerminate(client, false, cur_record_lsn);
			time_to_abort = true;
			break;
		}

		if (copybuf != NULL)
		{
			PQfreemem(copybuf);
			copybuf = NULL;
		}

		/*
		 * Is it time to ask the logical decoding client to flush?
		 */
		if (client->fsync_interval > 0 &&
			feTimestampDifferenceExceeds(client->last_fsync,
										 client->now,
										 client->fsync_interval))
		{
			/* the flushFunction manages the LogicalTrackLSN tracking */
			if (!(*client->flushFunction)(context))
			{
				/* errors have already been logged */
				goto error;
			}

			client->last_fsync = client->now;
		}

		/*
		 * Potentially send a status message to the primary.
		 */
		client->now = feGetCurrentTimestamp();

		if (client->standby_message_timeout > 0 &&
			feTimestampDifferenceExceeds(client->last_status,
										 client->now,
										 client->standby_message_timeout))
		{
			/* Time to send feedback! */
			if (!pgsqlSendFeedback(client, context, true, false))
			{
				goto error;
			}

			client->last_status = client->now;

			/* the endpos target might have been updated in the past */
			if (context->endpos != InvalidXLogRecPtr &&
				context->endpos <= cur_record_lsn)
			{
				log_warn("New endpos %X/%X is in the past, current "
						 "record LSN is %X/%X",
						 LSN_FORMAT_ARGS(context->endpos),
						 LSN_FORMAT_ARGS(cur_record_lsn));
			}
		}

		r = PQgetCopyData(conn, &copybuf, 1);
		if (r == 0)
		{
			/*
			 * In async mode, and no data available. We block on reading but
			 * not more than the specified timeout, so that we can send a
			 * response back to the client.
			 */
			fd_set input_mask;
			TimestampTz message_target = 0;
			TimestampTz fsync_target = 0;
			struct timeval timeout;
			struct timeval *timeoutptr = NULL;

			if (PQsocket(conn) < 0)
			{
				(void) pgsql_stream_log_error(pgsql, NULL, "invalid socket");
				goto error;
			}

			FD_ZERO(&input_mask);
			FD_SET(PQsocket(conn), &input_mask);

			/*
			 * The buffer ran out, which is not the same as the stream going
			 * quiet: a server that sends faster than we process has the next
			 * bytes waiting in the socket already.  Take them before calling
			 * the stream idle.
			 */
			struct timeval noWait = { 0, 0 };

			if (select(PQsocket(conn) + 1, &input_mask, NULL, NULL, &noWait) > 0)
			{
				if (PQconsumeInput(conn) == 0)
				{
					(void) pgsql_stream_log_error(
						pgsql,
						NULL,
						"could not receive data from WAL stream");
					goto error;
				}

				continue;
			}

			/* nothing left to process: a good time to make it durable */
			if (client->idleFunction != NULL &&
				!(*client->idleFunction)(context))
			{
				/* errors have already been logged */
				goto error;
			}

			FD_ZERO(&input_mask);
			FD_SET(PQsocket(conn), &input_mask);

			/* Compute when we need to wakeup to send a keepalive message. */
			if (client->standby_message_timeout)
			{
				message_target =
					client->last_status +
					(client->standby_message_timeout - 1) * ((int64) 1000);
			}

			/* Now compute when to wakeup. */
			if (message_target > 0 || fsync_target > 0)
			{
				TimestampTz targettime;
				long secs;
				int usecs;

				targettime = message_target;

				feTimestampDifference(client->now,
									  targettime,
									  &secs,
									  &usecs);
				if (secs <= 0)
				{
					timeout.tv_sec = 1; /* Always sleep at least 1 sec */
				}
				else
				{
					timeout.tv_sec = secs;
				}
				timeout.tv_usec = usecs;
				timeoutptr = &timeout;
			}

			r = select(PQsocket(conn) + 1, &input_mask, NULL, NULL, timeoutptr);
			if (r == 0 || (r < 0 && errno == EINTR))
			{
				/*
				 * Got a timeout or signal. Continue the loop and either
				 * deliver a status packet to the server or just go back into
				 * blocking.
				 */
				continue;
			}
			else if (r < 0)
			{
				(void) pgsql_stream_log_error(pgsql, NULL, "select failed: %m");
				goto error;
			}

			/* Else there is actually data on the socket */
			if (PQconsumeInput(conn) == 0)
			{
				(void) pgsql_stream_log_error(
					pgsql,
					NULL,
					"could not receive data from WAL stream");
				goto error;
			}
			continue;
		}

		/* End of copy stream */
		if (r == -1)
		{
			break;
		}

		/* Failure while reading the copy stream */
		if (r == -2)
		{
			(void) pgsql_stream_log_error(pgsql, NULL, "could not read COPY data");
			goto error;
		}

		/* Check the message type. */
		if (copybuf[0] == 'k')
		{
			int pos;
			bool replyRequested;
			bool endposReached = false;

			/*
			 * Parse the keepalive message, enclosed in the CopyData message.
			 * We just check if the server requested a reply, and ignore the
			 * rest.
			 */
			pos = 1;            /* skip msgtype 'k' */
			cur_record_lsn = fe_recvint64(&copybuf[pos]);

			/*
			 * Extract WAL location for keepalive messages in case we call
			 * keepaliveFunction (directly or via flushAndSendFeedback)
			 */
			context->cur_record_lsn = cur_record_lsn;

			client->current.written_lsn =
				Max(cur_record_lsn, client->current.written_lsn);

			pos += 8;           /* read WAL location */

			/* Extract server's system clock at the time of transmission */
			context->sendTime = fe_recvint64(&copybuf[pos]);

			pos += 8;           /* skip sendTime */

			if (r < pos + 1)
			{
				log_error("streaming header too small: %d", r);
				goto error;
			}
			replyRequested = copybuf[pos];

			if (client->endpos != InvalidXLogRecPtr && cur_record_lsn >= client->endpos)
			{
				/*
				 * If there's nothing to read on the socket until a keepalive
				 * we know that the server has nothing to send us; and if
				 * cur_record_lsn has passed endpos, we know nothing else can have
				 * committed before endpos.  So we can bail out now.
				 */
				endposReached = true;

				log_debug("pgsql_stream_logical: endpos reached on keepalive: "
						  "%X/%X",
						  LSN_FORMAT_ARGS(cur_record_lsn));
			}

			/* call the keepaliveFunction callback now, ignore errors */
			if (replyRequested)
			{
				context->now = client->now;

				(void) (*client->keepaliveFunction)(context);

				/* the keepalive function may advance written_lsn, update */
				client->startpos = client->current.written_lsn;
				client->feedback.written_lsn = client->current.written_lsn;
			}

			/* Send a reply, if necessary */
			if (replyRequested || endposReached)
			{
				if (!flushAndSendFeedback(client, context))
				{
					goto error;
				}
				client->last_status = client->now;
			}

			if (endposReached)
			{
				prepareToTerminate(client, true, InvalidXLogRecPtr);
				time_to_abort = true;
				break;
			}

			continue;
		}
		else if (copybuf[0] != 'w')
		{
			log_error("unrecognized streaming header: \"%c\"",
					  copybuf[0]);
			goto error;
		}

		/*
		 * Read the header of the XLogData message, enclosed in the CopyData
		 * message. We only need the WAL location field (dataStart), the rest
		 * of the header is ignored.
		 */
		hdr_len = 1;            /* msgtype 'w' */
		hdr_len += 8;           /* dataStart */
		hdr_len += 8;           /* walEnd */
		hdr_len += 8;           /* sendTime */
		if (r < hdr_len + 1)
		{
			log_error("streaming header too small: %d", r);
			goto error;
		}

		/* Extract WAL location for this block */
		cur_record_lsn = fe_recvint64(&copybuf[1]);

		/* Extract server's system clock at the time of transmission */
		context->sendTime = fe_recvint64(&copybuf[1 + 8 + 8]);

		if (client->endpos != InvalidXLogRecPtr &&
			cur_record_lsn > client->endpos)
		{
			/*
			 * We've read past our endpoint, so prepare to go away being
			 * cautious about what happens to our output data.
			 */
			log_debug("pgsql_stream_logical: endpos reached at %X/%X",
					  LSN_FORMAT_ARGS(cur_record_lsn));

			if (!flushAndSendFeedback(client, context))
			{
				goto error;
			}
			prepareToTerminate(client, false, cur_record_lsn);
			time_to_abort = true;
			break;
		}

		/* call the consumer function */
		context->cur_record_lsn = cur_record_lsn;
		context->buffer = copybuf + hdr_len;
		context->bufferLen = r - hdr_len;
		context->now = client->now;

		/* the tracking LSN information is updated in the writeFunction */
		if (!(*client->writeFunction)(context))
		{
			log_error("Failed to consume from the stream at pos %X/%X",
					  LSN_FORMAT_ARGS(cur_record_lsn));
			goto error;
		}

		if (client->endpos != InvalidXLogRecPtr &&
			cur_record_lsn > client->endpos)
		{
			/* endpos was exactly the record we just processed, we're done */
			log_debug("pgsql_stream_logical: endpos reached at %X/%X",
					  LSN_FORMAT_ARGS(cur_record_lsn));

			if (!flushAndSendFeedback(client, context))
			{
				goto error;
			}
			prepareToTerminate(client, false, cur_record_lsn);
			time_to_abort = true;
			break;
		}
	}
	res = PQgetResult(conn);
	if (PQresultStatus(res) == PGRES_COPY_OUT)
	{
		PQclear(res);

		/*
		 * We're doing a client-initiated clean exit and have sent CopyDone to
		 * the server. Drain any messages, so we don't miss a last-minute
		 * ErrorResponse. The walsender stops generating XLogData records once
		 * it sees CopyDone, so expect this to finish quickly. After CopyDone,
		 * it's too late for sendFeedback(), even if this were to take a long
		 * time. Hence, use synchronous-mode PQgetCopyData().
		 */
		while (1)
		{
			int r;

			if (copybuf != NULL)
			{
				PQfreemem(copybuf);
				copybuf = NULL;
			}
			r = PQgetCopyData(conn, &copybuf, 0);
			if (r == -1)
			{
				break;
			}
			if (r == -2)
			{
				log_error("could not read COPY data: %s",
						  PQerrorMessage(conn));
				time_to_abort = false;  /* unclean exit */
				goto error;
			}
		}

		res = PQgetResult(conn);
	}
	if (PQresultStatus(res) != PGRES_COMMAND_OK)
	{
		(void) pgsql_stream_log_error(
			pgsql,
			NULL,
			"unexpected termination of replication stream");

		goto error;
	}

	clear_results(pgsql);
	pgsql_finish(pgsql);

	/*
	 * Remember that we were asked to stop before we unset the signals, the
	 * caller must not reconnect then: when the follow supervisor terminates
	 * the receive process it waits for it to exit.
	 */
	context->stopRequested =
		asked_to_stop || asked_to_stop_fast || asked_to_quit;

	/* unset the signals which have been processed correctly now */
	(void) unset_signal_flags();

	/* call the closeFunction callback now */
	if (!(*client->closeFunction)(context))
	{
		/* errors have already been logged */
		return false;
	}

	return true;

error:
	if (copybuf != NULL)
	{
		PQfreemem(copybuf);
		copybuf = NULL;
	}

	/* do not attempt to clear_results() on protocol failure */
	PQclear(res);
	pgsql_finish(pgsql);

	return false;
}


/*
 * pgsql_stream_log_error logs an error message when something wrong happens
 * within a logical streaming connection.
 */
static void
pgsql_stream_log_error(PGSQL *pgsql, PGresult *res, const char *message)
{
	char *pqmessage = PQerrorMessage(pgsql->connection);

	if (strcmp(pqmessage, "") == 0)
	{
		log_error("%s", message);
	}
	else
	{
		LinesBuffer lbuf = { 0 };

		if (!splitLines(&lbuf, pqmessage))
		{
			/* errors have already been logged */
			return;
		}

		if (lbuf.count == 1)
		{
			log_error("%s: %s", message, lbuf.lines[0]);
		}
		else
		{
			/*
			 * PostgreSQL Error message contains several lines. Log each of
			 * them as a separate ERROR line here.
			 */
			log_error("%s:", message);

			for (uint64_t lineNumber = 0; lineNumber < lbuf.count; lineNumber++)
			{
				log_error("%s", lbuf.lines[lineNumber]);
			}
		}
	}

	if (res != NULL)
	{
		PQclear(res);
	}

	clear_results(pgsql);
	pgsql_finish(pgsql);
}


/*
 * pgsqlSendFeedback sends feedback to a logical replication connection.
 *
 * From postgres/src/bin/pg_basebackup/pg_recvlogical.c
 */
static bool
pgsqlSendFeedback(LogicalStreamClient *client,
				  LogicalStreamContext *context,
				  bool force,
				  bool replyRequested)
{
	PGconn *conn = client->pgsql.connection;

	char replybuf[1 + 8 + 8 + 8 + 8 + 1];
	int len = 0;

	/*
	 * we normally don't want to send superfluous feedback, but if it's
	 * because of a timeout we need to, otherwise wal_sender_timeout will kill
	 * us.
	 */
	if (!force &&
		client->feedback.written_lsn == client->current.written_lsn &&
		client->feedback.flushed_lsn == client->current.flushed_lsn)
	{
		return true;
	}

	replybuf[len] = 'r';
	len += 1;
	fe_sendint64(client->current.written_lsn, &replybuf[len]);   /* write */
	len += 8;
	fe_sendint64(client->current.flushed_lsn, &replybuf[len]); /* flush */
	len += 8;
	fe_sendint64(client->current.applied_lsn, &replybuf[len]);    /* apply */
	len += 8;
	fe_sendint64(client->now, &replybuf[len]);  /* sendTime */
	len += 8;
	replybuf[len] = replyRequested ? 1 : 0; /* replyRequested */
	len += 1;

	client->startpos = client->current.written_lsn;
	client->feedback.written_lsn = client->current.written_lsn;
	client->feedback.flushed_lsn = client->current.flushed_lsn;
	client->feedback.applied_lsn = client->current.applied_lsn;

	if (PQputCopyData(conn, replybuf, len) <= 0 || PQflush(conn))
	{
		log_error("could not send feedback packet: %s",
				  PQerrorMessage(conn));
		return false;
	}

	/* call the callback function from the streaming client first */
	context->forceFeedback = force;

	if ((*client->feedbackFunction)(context))
	{
		/* we might have a new endpos from the client callback */
		if (context->endpos != InvalidXLogRecPtr &&
			context->endpos != client->endpos)
		{
			client->endpos = context->endpos;
			log_info("endpos is now set to %X/%X",
					 LSN_FORMAT_ARGS(client->endpos));
		}
	}

	if (client->current.written_lsn != InvalidXLogRecPtr ||
		client->current.flushed_lsn != InvalidXLogRecPtr)
	{
		/* use same terms as in pg_stat_replication view */
		log_info("Reported write_lsn %X/%X, flush_lsn %X/%X, replay_lsn %X/%X",
				 LSN_FORMAT_ARGS(client->current.written_lsn),
				 LSN_FORMAT_ARGS(client->current.flushed_lsn),
				 LSN_FORMAT_ARGS(client->current.applied_lsn));
	}

	return true;
}


/*
 * If successful, *now is updated to the current timestamp just before sending
 * feedback.
 */
static bool
flushAndSendFeedback(LogicalStreamClient *client, LogicalStreamContext *context)
{
	/* call the flushFunction callback now */
	if (!(*client->flushFunction)(context))
	{
		/* errors have already been logged */
		return false;
	}

	client->now = feGetCurrentTimestamp();

	if (!pgsqlSendFeedback(client, context, true, false))
	{
		return false;
	}

	return true;
}


/*
 * Try to inform the server about our upcoming demise, but don't wait around or
 * retry on failure.
 */
static void
prepareToTerminate(LogicalStreamClient *client, bool keepalive, XLogRecPtr lsn)
{
	PGconn *conn = client->pgsql.connection;

	(void) PQputCopyEnd(conn, NULL);
	(void) PQflush(conn);

	if (asked_to_stop || asked_to_stop_fast || asked_to_quit)
	{
		log_debug("received signal to stop streaming, currently at %X/%X",
				  LSN_FORMAT_ARGS(client->current.written_lsn));
	}
	else if (keepalive)
	{
		log_debug("end position %X/%X reached by keepalive",
				  LSN_FORMAT_ARGS(client->endpos));
	}
	else
	{
		log_debug("end position %X/%X reached by WAL record at %X/%X",
				  LSN_FORMAT_ARGS(client->endpos),
				  LSN_FORMAT_ARGS(client->current.written_lsn));
	}
}


/*
 * Get block size from the connected Postgres instance.
 */
bool
pgsql_get_block_size(PGSQL *pgsql, int *blockSize)
{
	PGconn *conn = pgsql->connection;

	/* check connection existence */
	if (conn == NULL)
	{
		log_error("BUG: pgsql_get_block_size called with a NULL client connection");
		return false;
	}

	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_BIGINT, false };
	const char *query = "SELECT current_setting('block_size')";

	if (!pgsql_execute_with_params(pgsql, query, 0, NULL, NULL,
								   &context, &parseSingleValueResult))
	{
		/* errors have been logged already */
		return false;
	}

	if (!context.parsedOk)
	{
		log_error("Failed to get result from current_setting('block_size')");
		return false;
	}

	*blockSize = context.bigint;

	log_sql("pgsql_get_block_size: %d", *blockSize);
	return true;
}


/*
 * pgsql_replication_origin_oid calls pg_replication_origin_oid().
 */
bool
pgsql_replication_origin_oid(PGSQL *pgsql, char *nodeName, uint32_t *oid)
{
	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_BIGINT, false };

	const char *sql = "select pg_replication_origin_oid($1)";
	int paramCount = 1;
	Oid paramTypes[1] = { TEXTOID };
	const char *paramValues[1] = { nodeName };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   &context, &parseSingleValueResult))
	{
		log_error("Failed to get replication origin oid for \"%s\"", nodeName);
		return false;
	}

	*oid = context.isNull ? 0 : context.bigint;

	return true;
}


/*
 * pgsql_replication_origin_create calls pg_replication_origin_create() on the
 * given connection. The returned oid is ignored.
 */
bool
pgsql_replication_origin_create(PGSQL *pgsql, char *nodeName)
{
	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_BIGINT, false };

	const char *sql = "select pg_replication_origin_create($1)";
	int paramCount = 1;
	Oid paramTypes[1] = { TEXTOID };
	const char *paramValues[1] = { nodeName };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   &context, &parseSingleValueResult))
	{
		log_error("Failed to create replication origin \"%s\"", nodeName);
		return false;
	}

	return true;
}


/*
 * pgsql_replication_origin_drop calls pg_replication_origin_drop.
 */
bool
pgsql_replication_origin_drop(PGSQL *pgsql, char *nodeName)
{
	char *sql =
		"SELECT pg_replication_origin_drop(roname) "
		"  FROM pg_replication_origin "
		" WHERE roname = $1";
	int paramCount = 1;
	Oid paramTypes[1] = { TEXTOID };
	const char *paramValues[1] = { nodeName };

	log_info("Dropping replication origin \"%s\"", nodeName);

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   NULL, NULL))
	{
		log_error("Failed to drop replication origin \"%s\"", nodeName);
		return false;
	}

	return true;
}


/*
 * pgsql_replication_origin_session_setup calls the function
 * pg_replication_origin_session_setup().
 */
bool
pgsql_replication_origin_session_setup(PGSQL *pgsql, char *nodeName)
{
	const char *sql = "select pg_replication_origin_session_setup($1)";
	int paramCount = 1;
	Oid paramTypes[1] = { TEXTOID };
	const char *paramValues[1] = { nodeName };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   NULL, NULL))
	{
		log_error("Failed to setup replication origin session for node \"%s\"",
				  nodeName);
		return false;
	}

	return true;
}


/*
 * pgsql_replication_origin_xact_setup calls pg_replication_origin_xact_setup().
 */
bool
pgsql_replication_origin_xact_setup(PGSQL *pgsql,
									char *origin_lsn,
									char *origin_timestamp)
{
	const char *sql = "select pg_replication_origin_xact_setup($1, $2)";
	int paramCount = 2;
	Oid paramTypes[2] = { LSNOID, TIMESTAMPTZOID };
	const char *paramValues[2] = { origin_lsn, origin_timestamp };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   NULL, NULL))
	{
		log_error("Failed to setup replication origin transaction at "
				  "origin LSN %s and origin timestamp \"%s\"",
				  origin_lsn,
				  origin_timestamp);
		return false;
	}

	return true;
}


/*
 * pgsql_replication_origin_advance calls pg_replication_origin_advance().
 */
bool
pgsql_replication_origin_advance(PGSQL *pgsql, char *nodeName, char *lsn)
{
	const char *sql = "select pg_replication_origin_advance($1, $2)";
	int paramCount = 2;
	Oid paramTypes[2] = { TEXTOID, LSNOID };
	const char *paramValues[2] = { nodeName, lsn };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   NULL, NULL))
	{
		log_error("Failed to advance replication origin for \"%s\" at LSN %s",
				  nodeName, lsn);
		return false;
	}

	return true;
}


/*
 * pgsql_replication_origin_progress calls pg_replication_origin_progress().
 */
bool
pgsql_replication_origin_progress(PGSQL *pgsql,
								  char *nodeName,
								  bool flush,
								  uint64_t *lsn)
{
	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_STRING, false };

	const char *sql = "select pg_replication_origin_progress($1, $2)";
	int paramCount = 2;
	Oid paramTypes[2] = { TEXTOID, BOOLOID };
	const char *paramValues[2] = { nodeName, flush ? "t" : "f" };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   &context, &parseSingleValueResult))
	{
		log_error("Failed to fetch progress of replication origin for \"%s\"",
				  nodeName);
		return false;
	}

	if (context.isNull)
	{
		/* when we get a NULL, return 0/0 instead */
		*lsn = InvalidXLogRecPtr;
	}
	else
	{
		if (!parseLSN(context.strVal, lsn))
		{
			log_error("Failed to parse LSN \"%s\" returned from "
					  "pg_replication_origin_progress('%s', %s)",
					  context.strVal,
					  nodeName,
					  flush ? "true" : "false");

			return false;
		}
	}

	return true;
}


/*
 * pgsql_replication_slot_exists checks that a replication slot with the given
 * slotName exists on the Postgres server.
 */
bool
pgsql_replication_slot_exists(PGSQL *pgsql, const char *slotName,
							  bool *slotExists, uint64_t *lsn)
{
	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_STRING, false };
	char *sql =
		pgsql->pgversion_num < 90600
		?

		/* Postgres 9.5 does not have confirmed_flush_lsn */
		"SELECT restart_lsn "
		"FROM pg_replication_slots WHERE slot_name = $1"
		:
		"SELECT confirmed_flush_lsn "
		"FROM pg_replication_slots WHERE slot_name = $1";

	int paramCount = 1;
	Oid paramTypes[1] = { NAMEOID };
	const char *paramValues[1] = { slotName };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   &context, &parseSingleValueResult))
	{
		/* errors have already been logged */
		return false;
	}

	if (context.ntuples == 0)
	{
		/* we receive 0 rows in the result when the slot does not exist yet */
		*slotExists = false;
		return true;
	}

	/* the parsedOk status is only updated when ntuples == 1 */
	if (!context.parsedOk)
	{
		log_error("Failed to check if the replication slot \"%s\" exists",
				  slotName);
		return false;
	}

	*slotExists = context.ntuples == 1;

	if (*slotExists)
	{
		if (context.isNull)
		{
			/* when we get a NULL, return 0/0 instead */
			*lsn = InvalidXLogRecPtr;
		}
		else
		{
			if (!parseLSN(context.strVal, lsn))
			{
				log_error("Failed to parse LSN \"%s\" returned from "
						  "confirmed_flush_lsn for slot \"%s\"",
						  context.strVal,
						  slotName);

				return false;
			}
		}
	}

	return true;
}


/*
 * pgsql_drop_replication_slot drops a given replication slot.
 */
bool
pgsql_drop_replication_slot(PGSQL *pgsql, const char *slotName)
{
	char *sql =
		"SELECT pg_drop_replication_slot(slot_name) "
		"  FROM pg_replication_slots "
		" WHERE slot_name = $1";
	Oid paramTypes[1] = { TEXTOID };
	const char *paramValues[1] = { slotName };

	log_info("Dropping replication slot \"%s\"", slotName);

	return pgsql_execute_with_params(pgsql, sql,
									 1, paramTypes, paramValues,
									 NULL, NULL);
}


/* Context used when fetching pgcopydb's own reserved object OIDs */
typedef struct PgcopydbReservedOidsContext
{
	char sqlstate[SQLSTATE_LENGTH];
	bool parsedOk;
	PgcopydbReservedOids *oids;
} PgcopydbReservedOidsContext;


/*
 * parsePgcopydbReservedOids parses the result of the query that resolves
 * the "pgcopydb" schema's OID and the DDL event trigger's OID, run by
 * pgsql_get_pgcopydb_reserved_oids.
 */
static void
parsePgcopydbReservedOids(void *ctx, PGresult *result)
{
	PgcopydbReservedOidsContext *context = (PgcopydbReservedOidsContext *) ctx;

	if (PQntuples(result) != 1 || PQnfields(result) != 2)
	{
		log_error("Query returned %d rows and %d columns, expected 1 and 2",
				  PQntuples(result), PQnfields(result));
		context->parsedOk = false;
		return;
	}

	if (!PQgetisnull(result, 0, 0))
	{
		char *value = PQgetvalue(result, 0, 0);

		if (!stringToUInt32(value, &(context->oids->schemaOid)))
		{
			log_error("Failed to parse schema oid \"%s\"", value);
			context->parsedOk = false;
			return;
		}
	}

	if (!PQgetisnull(result, 0, 1))
	{
		char *value = PQgetvalue(result, 0, 1);

		if (!stringToUInt32(value, &(context->oids->eventTriggerOid)))
		{
			log_error("Failed to parse event trigger oid \"%s\"", value);
			context->parsedOk = false;
			return;
		}
	}

	context->parsedOk = true;
}


/* Context used when fetching the OIDs of functions owned by a schema */
typedef struct SchemaProcOidsContext
{
	char sqlstate[SQLSTATE_LENGTH];
	bool parsedOk;
	uint32_t *array;
	int count;
}   SchemaProcOidsContext;


/*
 * parseSchemaProcOids parses the result of the query that lists the OIDs
 * of every function (pg_proc entry) owned by a given schema, run by
 * pgsql_get_pgcopydb_reserved_oids.
 */
static void
parseSchemaProcOids(void *ctx, PGresult *result)
{
	SchemaProcOidsContext *context = (SchemaProcOidsContext *) ctx;
	int nTuples = PQntuples(result);

	context->array = (uint32_t *) calloc(nTuples, sizeof(uint32_t));

	if (context->array == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		context->parsedOk = false;
		return;
	}

	for (int i = 0; i < nTuples; i++)
	{
		if (!stringToUInt32(PQgetvalue(result, i, 0), &(context->array[i])))
		{
			log_error("Failed to parse proc oid \"%s\"", PQgetvalue(result, i, 0));
			context->parsedOk = false;
			return;
		}
	}

	context->count = nTuples;
	context->parsedOk = true;
}


/*
 * pgsql_get_pgcopydb_reserved_oids resolves the OIDs of pgcopydb's own
 * reserved objects on the given connection (see pgcmd.h): the "pgcopydb"
 * schema, the event trigger `pgcopydb stream event-trigger` installs, and
 * the OIDs of every function living in that schema (the only kind of
 * object it currently ever holds).
 *
 * Any object that was never installed (nobody ran `pgcopydb stream
 * event-trigger` on this source) is simply absent: schemaOid and
 * eventTriggerOid are left at 0, and schemaObjectOidsCount is 0. A plain
 * OID comparison against 0 never matches a real archive item, so callers
 * don't need to special-case "not installed" themselves.
 *
 * The connection is expected to be opened and closed by the caller.
 */
bool
pgsql_get_pgcopydb_reserved_oids(PGSQL *pgsql, PgcopydbReservedOids *oids)
{
	*oids = (PgcopydbReservedOids) {
		0
	};

	char *sql =
		"select"
		"  (select oid from pg_namespace where nspname = $1),"
		"  (select oid from pg_event_trigger where evtname = $2)";

	Oid paramTypes[2] = { TEXTOID, TEXTOID };
	const char *paramValues[2] = {
		PGCOPYDB_DDL_EVENT_TRIGGER_SCHEMA,
		PGCOPYDB_DDL_EVENT_TRIGGER_NAME
	};

	PgcopydbReservedOidsContext context = { .oids = oids };

	if (!pgsql_execute_with_params(pgsql, sql,
								   2, paramTypes, paramValues,
								   &context, &parsePgcopydbReservedOids) ||
		!context.parsedOk)
	{
		log_error("Failed to resolve pgcopydb's own reserved object OIDs");
		return false;
	}

	if (oids->schemaOid == 0)
	{
		/* nobody ever installed anything in the reserved schema */
		return true;
	}

	char *procSql = "select oid from pg_proc where pronamespace = $1";

	Oid procParamTypes[1] = { OIDOID };
	IntString schemaOidStr = intToString(oids->schemaOid);
	const char *procParamValues[1] = { schemaOidStr.strValue };

	SchemaProcOidsContext procContext = { 0 };

	if (!pgsql_execute_with_params(pgsql, procSql,
								   1, procParamTypes, procParamValues,
								   &procContext, &parseSchemaProcOids) ||
		!procContext.parsedOk)
	{
		log_error("Failed to resolve functions owned by the \"%s\" schema",
				  PGCOPYDB_DDL_EVENT_TRIGGER_SCHEMA);
		return false;
	}

	oids->schemaObjectOids = procContext.array;
	oids->schemaObjectOidsCount = procContext.count;

	return true;
}


/*
 * pgsql_get_event_trigger_oids_in_schemas resolves the OIDs of the event
 * triggers whose trigger function lives in one of the given schemas.
 *
 * An event trigger is a database-global object, not a schema member, so
 * excluding a schema does not exclude the event triggers that call functions
 * in it. This lets the caller skip them by OID in the pg_restore --use-list.
 *
 * On success *oids is a malloc'ed array of *count entries, owned by the
 * caller. When schemas is empty no query is run and *oids is NULL.
 */
bool
pgsql_get_event_trigger_oids_in_schemas(PGSQL *pgsql,
										SourceFilterSchemaList *schemas,
										uint32_t **oids,
										int *count)
{
	*oids = NULL;
	*count = 0;

	if (schemas->count == 0)
	{
		return true;
	}

	/* build a text[] literal, escaping backslashes and double quotes */
	PQExpBuffer array = createPQExpBuffer();

	appendPQExpBufferChar(array, '{');

	for (int i = 0; i < schemas->count; i++)
	{
		if (i > 0)
		{
			appendPQExpBufferChar(array, ',');
		}

		appendPQExpBufferChar(array, '"');

		for (const char *c = schemas->array[i].nspname; *c != '\0'; c++)
		{
			if (*c == '"' || *c == '\\')
			{
				appendPQExpBufferChar(array, '\\');
			}

			appendPQExpBufferChar(array, *c);
		}

		appendPQExpBufferChar(array, '"');
	}

	appendPQExpBufferChar(array, '}');

	if (PQExpBufferBroken(array))
	{
		log_error(ALLOCATION_FAILED_ERROR);
		destroyPQExpBuffer(array);
		return false;
	}

	char *sql =
		"select t.oid"
		"  from pg_event_trigger t"
		"  join pg_proc p on p.oid = t.evtfoid"
		"  join pg_namespace n on n.oid = p.pronamespace"
		" where n.nspname = any($1::text[])";

	Oid paramTypes[1] = { TEXTOID };
	const char *paramValues[1] = { array->data };

	SchemaProcOidsContext context = { 0 };

	bool success = pgsql_execute_with_params(pgsql, sql,
											 1, paramTypes, paramValues,
											 &context, &parseSchemaProcOids);

	destroyPQExpBuffer(array);

	if (!success || !context.parsedOk)
	{
		log_error("Failed to resolve the event triggers whose function "
				  "lives in an excluded schema");
		free(context.array);
		return false;
	}

	*oids = context.array;
	*count = context.count;

	return true;
}


/*
 * pgsql_create_publication creates a publication FOR TABLE <table list>
 * by querying pg_tables directly on the live source connection.  Excludes
 * system schemas and the pgcopydb internal schema.  Uses only CREATE
 * privilege on the database — no superuser needed.
 *
 * When filters is non-NULL, exclude-table and exclude-schema entries are
 * applied so that the publication matches the user-specified filter, giving
 * true server-side filtering for the pgoutput plugin.
 */

typedef struct PublicationTableListContext
{
	PQExpBuffer tableList;
	bool hasTable;
} PublicationTableListContext;

static void
publication_table_list_parse(void *ctx, PGresult *result)
{
	PublicationTableListContext *context = (PublicationTableListContext *) ctx;
	int nTuples = PQntuples(result);

	for (int i = 0; i < nTuples; i++)
	{
		char *schemaname = PQgetvalue(result, i, 0);
		char *tablename = PQgetvalue(result, i, 1);

		if (context->hasTable)
		{
			appendPQExpBufferStr(context->tableList, ", ");
		}

		appendPQExpBuffer(context->tableList, "\"%s\".\"%s\"",
						  schemaname, tablename);
		context->hasTable = true;
	}
}


/*
 * appendStringLiteralPub appends a SQL string literal (single-quoted,
 * with internal single quotes doubled) to the buffer.
 */
static void
appendStringLiteralPub(PQExpBuffer buf, const char *str)
{
	appendPQExpBufferChar(buf, '\'');
	for (const char *p = str; *p; p++)
	{
		if (*p == '\'')
		{
			appendPQExpBufferChar(buf, '\'');
		}
		appendPQExpBufferChar(buf, *p);
	}
	appendPQExpBufferChar(buf, '\'');
}


bool
pgsql_create_publication(PGSQL *pgsql, const char *pubName,
						 SourceFilters *filters)
{
	PQExpBuffer query = createPQExpBuffer();
	if (query == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		return false;
	}

	appendPQExpBufferStr(query,
						 "SELECT schemaname, tablename"
						 " FROM pg_tables"
						 " WHERE schemaname NOT IN"
						 " ('pg_catalog', 'information_schema', 'pgcopydb')");

	if (filters != NULL)
	{
		/*
		 * For include-only filter: restrict to specified schemas and tables.
		 * We build an AND ( ... ) clause that ORs together all allowed entries.
		 */
		if (filters->type == SOURCE_FILTER_TYPE_INCL)
		{
			bool firstCond = true;

			appendPQExpBufferStr(query, " AND (");

			for (int i = 0; i < filters->includeOnlySchemaList.count; i++)
			{
				if (!firstCond)
				{
					appendPQExpBufferStr(query, " OR ");
				}

				appendPQExpBufferStr(query, "schemaname = ");
				appendStringLiteralPub(query,
									   filters->includeOnlySchemaList.array[i].nspname);
				firstCond = false;
			}

			for (int i = 0; i < filters->includeOnlyTableList.count; i++)
			{
				if (!firstCond)
				{
					appendPQExpBufferStr(query, " OR ");
				}

				appendPQExpBufferStr(query, "(schemaname = ");
				appendStringLiteralPub(query,
									   filters->includeOnlyTableList.array[i].nspname);
				appendPQExpBufferStr(query, " AND tablename = ");
				appendStringLiteralPub(query,
									   filters->includeOnlyTableList.array[i].relname);
				appendPQExpBufferChar(query, ')');
				firstCond = false;
			}

			if (firstCond)
			{
				/* No include entries: include nothing → publication FOR ALL TABLES won't work */
				appendPQExpBufferStr(query, "false");
			}

			appendPQExpBufferChar(query, ')');
		}

		/*
		 * For exclude filter: strip out specified schemas and tables.
		 */
		if (filters->type == SOURCE_FILTER_TYPE_EXCL ||
			filters->type == SOURCE_FILTER_TYPE_LIST_EXCL ||
			filters->type == SOURCE_FILTER_TYPE_LIST_NOT_INCL)
		{
			for (int i = 0; i < filters->excludeSchemaList.count; i++)
			{
				appendPQExpBufferStr(query, " AND schemaname != ");
				appendStringLiteralPub(query,
									   filters->excludeSchemaList.array[i].nspname);
			}

			for (int i = 0; i < filters->excludeTableList.count; i++)
			{
				appendPQExpBufferStr(query,
									 " AND NOT (schemaname = ");
				appendStringLiteralPub(query,
									   filters->excludeTableList.array[i].nspname);
				appendPQExpBufferStr(query, " AND tablename = ");
				appendStringLiteralPub(query,
									   filters->excludeTableList.array[i].relname);
				appendPQExpBufferChar(query, ')');
			}
		}
	}

	appendPQExpBufferStr(query, " ORDER BY schemaname, tablename");

	PQExpBuffer tableList = createPQExpBuffer();
	if (tableList == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		destroyPQExpBuffer(query);
		return false;
	}

	PublicationTableListContext ctx = {
		.tableList = tableList,
		.hasTable = false
	};

	if (!pgsql_execute_with_params(pgsql, query->data, 0, NULL, NULL,
								   &ctx, &publication_table_list_parse))
	{
		destroyPQExpBuffer(query);
		destroyPQExpBuffer(tableList);
		return false;
	}

	destroyPQExpBuffer(query);

	PQExpBuffer sql = createPQExpBuffer();
	if (sql == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		destroyPQExpBuffer(tableList);
		return false;
	}

	if (ctx.hasTable)
	{
		appendPQExpBuffer(sql, "CREATE PUBLICATION \"%s\" FOR TABLE %s",
						  pubName, tableList->data);
	}
	else
	{
		appendPQExpBuffer(sql, "CREATE PUBLICATION \"%s\"", pubName);
	}

	destroyPQExpBuffer(tableList);

	log_info("Creating publication \"%s\"", pubName);
	log_debug("%s", sql->data);

	bool result = pgsql_execute(pgsql, sql->data);
	destroyPQExpBuffer(sql);
	return result;
}


/*
 * pgsql_drop_publication drops a publication by name (IF EXISTS).
 */
bool
pgsql_drop_publication(PGSQL *pgsql, const char *pubName)
{
	char sql[BUFSIZE];
	sformat(sql, sizeof(sql), "DROP PUBLICATION IF EXISTS \"%s\"", pubName);

	log_info("Dropping publication \"%s\"", pubName);
	return pgsql_execute(pgsql, sql);
}


/*
 * pgsql_table_exists checks that a table with the given name exists on the
 * Postgres server.
 */
bool
pgsql_table_exists(PGSQL *pgsql,
				   uint32_t oid,
				   const char *nspname,
				   const char *relname,
				   bool *exists)
{
	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_BOOL, false };

	char *existsQuery =
		"select exists( "
		"         select 1 "
		"           from pg_class c "
		"                join pg_namespace n on n.oid = c.relnamespace "
		"          where c.oid = $1 "
		"            and format('%I', n.nspname) = $2 "
		"            and format('%I', c.relname) = $3"
		"       )";

	int paramCount = 3;
	const Oid paramTypes[3] = { OIDOID, TEXTOID, TEXTOID };
	const char *paramValues[3] = { 0 };

	IntString oidStr = intToString(oid);
	paramValues[0] = oidStr.strValue;
	paramValues[1] = nspname;
	paramValues[2] = relname;

	if (!pgsql_execute_with_params(pgsql, existsQuery,
								   paramCount, paramTypes, paramValues,
								   &context, &parseSingleValueResult))
	{
		log_error("Failed to check if \"%s\".\"%s\" exists", nspname, relname);
		return false;
	}

	if (!context.parsedOk)
	{
		log_error("Failed to check if \"%s\".\"%s\" exists", nspname, relname);
		return false;
	}

	*exists = context.boolVal;

	return true;
}


/*
 * pgsql_role_exists checks that a role with the given roleName exists on the
 * Postgres server.
 */
bool
pgsql_role_exists(PGSQL *pgsql, const char *roleName, bool *exists)
{
	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_BOOL, false };
	char *sql = "SELECT 1 FROM pg_roles WHERE rolname = $1";
	int paramCount = 1;
	Oid paramTypes[1] = { NAMEOID };
	const char *paramValues[1] = { roleName };

	if (!pgsql_execute_with_params(pgsql, sql,
								   paramCount, paramTypes, paramValues,
								   &context, &fetchedRows))
	{
		/* errors have already been logged */
		return false;
	}

	if (!context.parsedOk)
	{
		log_error("Failed to check if the role \"%s\" already exists",
				  roleName);
		return false;
	}

	/* we receive 0 rows in the result when the role does not exist yet */
	*exists = context.intVal == 1;

	return true;
}


/*
 * pgsql_configuration_exists checks that a configuration exists on the
 * Postgres server.
 */
bool
pgsql_configuration_exists(PGSQL *pgsql, const char *setconfig, bool *exists)
{
	char *sql = "select exists(select name from pg_settings WHERE name = $1)";

	char *configName = strdup(setconfig);
	char *equalsSign = strchr(configName, '=');
	if (equalsSign != NULL)
	{
		*equalsSign = '\0';
	}

	int paramCount = 1;
	Oid paramTypes[1] = { TEXTOID };
	const char *paramValues[1] = { configName };

	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_BOOL, false };

	if (!pgsql_execute_with_params(pgsql, sql, paramCount, paramTypes, paramValues,
								   &context, &parseSingleValueResult))
	{
		return false;
	}

	if (!context.parsedOk)
	{
		log_error(
			"Failed to check if target database contains the configuration, see above for details");
		return false;
	}

	*exists = context.boolVal;

	return true;
}


/*
 * pgsql_current_wal_flush_lsn calls pg_current_wal_flush_lsn().
 */
bool
pgsql_current_wal_flush_lsn(PGSQL *pgsql, uint64_t *lsn)
{
	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_STRING, false };

	const char *sql = "select pg_current_wal_flush_lsn()";

	/*
	 * Postgres function pg_current_wal_flush_lsn() has had different names.
	 */
	if (pgsql->pgversion_num < 90600)
	{
		/* Postgres 9.5 only had that one */
		sql = "select pg_current_xlog_location()";
	}
	else if (pgsql->pgversion_num < 100000)
	{
		/* Postgres 9.6 then had that new one */
		sql = "select pg_current_xlog_flush_location()";
	}

	if (!pgsql_execute_with_params(pgsql, sql, 0, NULL, NULL,
								   &context, &parseSingleValueResult))
	{
		log_error("Failed to call pg_current_wal_flush_lsn()");
		return false;
	}

	if (context.isNull)
	{
		/* when we get a NULL, return 0/0 instead */
		*lsn = InvalidXLogRecPtr;
	}
	else
	{
		if (!parseLSN(context.strVal, lsn))
		{
			log_error("Failed to parse LSN \"%s\" returned from "
					  "pg_current_wal_flush_lsn()",
					  context.strVal);

			return false;
		}
	}

	return true;
}


/*
 * pgsql_emit_endpos_marker calls pg_logical_emit_message() on the source and
 * returns the LSN of the message it just wrote, to be used as an --current
 * endpos that logical decoding is guaranteed to actually reach.
 *
 * pg_current_wal_flush_lsn() (the previous implementation of --current) can
 * return a position past the last LSN logical decoding's confirmed_flush
 * will ever report on its own when nothing writes to the source afterward:
 * a replication slot only confirms flush up to record boundaries it has
 * decoded, and an arbitrary WAL offset is not guaranteed to fall on one.
 * When that happens, `pgcopydb follow`'s receive side waits forever for its
 * own flush_lsn to catch up to that endpos, never signals "done", and the
 * apply side -- which only flushes its own libpq pipeline once endpos is
 * reached (see stream_apply_flush_pipeline in ld_apply.c) -- never applies
 * the work it already queued. No error is logged anywhere; `follow` simply
 * never finishes.
 *
 * A message written by pg_logical_emit_message() always produces its own
 * decodable WAL record that every logical decoding output plugin reports
 * back as received and flushed once decoded, regardless of what the plugin
 * or pgcopydb's own filtering does with its content (filtering happens
 * after decode). Using that record's own LSN as the endpos guarantees it is
 * reachable.
 *
 * The message is written transactional (first argument true), run as a
 * single top-level statement so it commits immediately as its own
 * implicit one-statement transaction: pgcopydb's receive/transform/apply
 * pipeline discovers work by finding complete transactions bounded by a
 * BEGIN/COMMIT pair (see ld_store_iter_output), not by raw LSN alone. A
 * non-transactional message has no such pair and is never picked up by
 * that machinery, so flush_lsn never advances past it either -- the same
 * hang this function exists to avoid, just moved one message later.
 *
 * The content is a {"type": "endpos"} JSON envelope under the "pgcopydb"
 * prefix, matching the typed-message convention a pgoutput decoder may
 * apply to every message under that prefix (type "ddl" being the only
 * one it ever acts on): an unrecognised type there is logged and skipped,
 * not an error, but a message that fails to parse as JSON at all, or
 * parses but has no "type" key, is treated as a real error. Plain text
 * here would hit that second case and turn this fix into a hard failure
 * on every cutover. "endpos" is simply a type no decoder's dispatch table
 * recognises, by construction, so it always falls through to that safe
 * skip, now and if this prefix's message vocabulary grows later.
 */
bool
pgsql_emit_endpos_marker(PGSQL *pgsql, uint64_t *lsn)
{
	if (pgsql->pgversion_num < 90600)
	{
		/* pg_logical_emit_message() does not exist before Postgres 9.6 */
		return pgsql_current_wal_flush_lsn(pgsql, lsn);
	}

	SingleValueResultContext context = { { 0 }, PGSQL_RESULT_STRING, false };

	const char *sql =
		"select pg_logical_emit_message(true, 'pgcopydb', "
		"'{\"type\": \"endpos\"}')";

	if (!pgsql_execute_with_params(pgsql, sql, 0, NULL, NULL,
								   &context, &parseSingleValueResult))
	{
		log_error("Failed to call pg_logical_emit_message()");
		return false;
	}

	if (context.isNull)
	{
		*lsn = InvalidXLogRecPtr;
	}
	else
	{
		if (!parseLSN(context.strVal, lsn))
		{
			log_error("Failed to parse LSN \"%s\" returned from "
					  "pg_logical_emit_message()",
					  context.strVal);

			return false;
		}
	}

	return true;
}


/*
 * pgsql_escape_identifier escapes PostgreSQL identifiers and always encloses
 * the resulting string in quotes. It utilizes the PQescapeIdentifier function
 * (https://www.postgresql.org/docs/current/libpq-exec.html#LIBPQ-PQESCAPEIDENTIFIER).
 */
char *
pgsql_escape_identifier(PGSQL *pgsql, char *src)
{
	PGconn *conn = pgsql != NULL ? pgsql->connection : NULL;

	/*
	 * When there is no live connection (e.g. transform --target - in a
	 * unit-test context) fall back to a simple local quoting: wrap the
	 * identifier in double quotes and escape any embedded double quotes by
	 * doubling them.  This is correct for ASCII identifiers; for non-ASCII
	 * identifiers the server-side PQescapeIdentifier is preferred because it
	 * knows the connection encoding.
	 */
	if (conn == NULL)
	{
		size_t srclen = strlen(src);

		/* worst case: every char is a double-quote → 2×srclen, plus 2 outer quotes + NUL */
		char *local = (char *) malloc(2 * srclen + 3);

		if (local == NULL)
		{
			log_error("Failed to allocate memory for local identifier escape of %s",
					  src);
			return NULL;
		}

		char *p = local;
		*p++ = '"';
		for (size_t i = 0; i < srclen; i++)
		{
			if (src[i] == '"')
			{
				*p++ = '"';  /* double any embedded double-quote */
			}
			*p++ = src[i];
		}
		*p++ = '"';
		*p = '\0';

		return local;
	}

	char *escapedIdentifier = PQescapeIdentifier(conn, src, strlen(src));

	if (escapedIdentifier == NULL)
	{
		log_error("Failed to escape identifier %s", src);
		return NULL;
	}

	/*
	 * The PQescapeIdentifier function returns a string that is allocated
	 * using C's malloc. However, we use libgc to manage memory with in
	 * pgcopydb, so we need to copy the string into a new memory location
	 * that is managed by libgc.
	 *
	 * Please note that the below strdup is a macro that uses libgc's
	 * GC_strdup function which is defined in defaults.h.
	 */
	char *escapedIdentifierCopy = strdup(escapedIdentifier);

	if (escapedIdentifierCopy == NULL)
	{
		log_error("Failed to allocate memory for escaped identifier %s",
				  escapedIdentifier);
		return NULL;
	}

	/*
	 * Free escapedIdentifier as we already copied the string into a memory
	 * location managed by libgc.
	 */
	PQfreemem(escapedIdentifier);

	return escapedIdentifierCopy;
}


/*
 * FilterNormalizeContext is the callback context for parseFilterNormalize.
 */
typedef struct FilterNormalizeContext
{
	char sqlstate[SQLSTATE_LENGTH];
	SourceFilters *filters;
	bool parsedOk;
	int errorCount;
} FilterNormalizeContext;


/*
 * parseFilterNormalize processes one (or more, in non-single-row mode) result
 * rows from the validation query and writes the canonical names back into the
 * SourceFilters struct.
 *
 * Column layout:
 *   0  kind            ('schema' | 'table')
 *   1  input           (user-supplied name, used as the match key)
 *   2  is_include_only (boolean: true = include-only list, false = exclude list)
 *   3  nspname         (NULL when not found)
 *   4  relname         (NULL when not a table hit, or not found)
 *   5  quoted_nspname  (quote_ident output; NULL when nspname is NULL)
 *   6  quoted_relname  (quote_ident output; NULL when relname is NULL)
 *
 * NULL nspname means the object was not found in the catalog.  For include-only
 * entries that is a hard error.  For exclude entries it is a no-op (pg_dump
 * silently ignores exclusion patterns that match nothing).
 */
static void
parseFilterNormalize(void *ctx, PGresult *result)
{
	FilterNormalizeContext *context = (FilterNormalizeContext *) ctx;
	SourceFilters *filters = context->filters;

	ExecStatusType status = PQresultStatus(result);

	if (status != PGRES_TUPLES_OK && status != PGRES_SINGLE_TUPLE)
	{
		log_error("Failed to validate filter names: %s",
				  PQresultErrorMessage(result));
		context->parsedOk = false;
		return;
	}

	int ntuples = PQntuples(result);

	for (int row = 0; row < ntuples; row++)
	{
		char *kind = PQgetvalue(result, row, 0);
		char *input = PQgetvalue(result, row, 1);
		bool isIncludeOnly = strcmp(PQgetvalue(result, row, 2), "t") == 0;
		bool nspIsNull = PQgetisnull(result, row, 3);
		char *nspname = nspIsNull ? NULL : PQgetvalue(result, row, 3);
		bool relIsNull = PQgetisnull(result, row, 4);
		char *relname = relIsNull ? NULL : PQgetvalue(result, row, 4);
		char *quotedNsp = PQgetisnull(result, row, 5) ? NULL : PQgetvalue(result, row, 5);
		char *quotedRel = PQgetisnull(result, row, 6) ? NULL : PQgetvalue(result, row, 6);

		if (nspIsNull)
		{
			if (isIncludeOnly)
			{
				log_error("Failed to find %s \"%s\" in the source database catalogs; "
						  "check that the name exists and is correctly quoted "
						  "(uppercase and special characters require double-quotes)",
						  kind, input);
				++context->errorCount;
			}
			else
			{
				log_notice("Exclude filter %s \"%s\" does not exist in the source "
						   "database — exclusion is a no-op",
						   kind, input);
			}
			continue;
		}

		if (strcmp(kind, "schema") == 0)
		{
			SourceFilterSchemaList *schemaLists[2] = {
				&filters->includeOnlySchemaList,
				&filters->excludeSchemaList
			};

			for (int li = 0; li < 2; li++)
			{
				for (int i = 0; i < schemaLists[li]->count; i++)
				{
					SourceFilterSchema *schema = &schemaLists[li]->array[i];

					if (streq(schema->nspname, input))
					{
						strlcpy(schema->nspname,
								nspname,
								sizeof(schema->nspname));
						strlcpy(schema->restoreListName,
								quotedNsp,
								sizeof(schema->restoreListName));
					}
				}
			}
		}
		else
		{
			/* table — match by reconstructed "nspname"."relname" key */
			SourceFilterTableList *tableLists[4] = {
				&filters->includeOnlyTableList,
				&filters->excludeTableList,
				&filters->excludeTableDataList,
				&filters->excludeIndexList
			};

			for (int li = 0; li < 4; li++)
			{
				for (int i = 0; i < tableLists[li]->count; i++)
				{
					SourceFilterTable *table = &tableLists[li]->array[i];

					char tableInput[PG_NAMEDATALEN_FQ];

					sformat(tableInput, sizeof(tableInput), "\"%s\".\"%s\"",
							table->nspname, table->relname);

					if (streq(tableInput, input))
					{
						strlcpy(table->nspname, nspname, sizeof(table->nspname));
						strlcpy(table->relname, relname, sizeof(table->relname));

						(void) quotedRel;
					}
				}
			}
		}
	}
}


/*
 * filters_validate_and_normalize resolves every name in the filters config
 * against the live source-database catalogs using a single UNION ALL query:
 *
 *   schemas  → to_regnamespace()  → returns nspname + quote_ident(nspname)
 *   tables   → to_regclass()      → returns nspname + relname (from pg_class)
 *
 * A NULL result (object not found) is treated differently depending on the
 * filter list:
 *
 *   include-only lists  → hard error; the copy would silently include nothing
 *   exclude lists       → notice + no-op (pg_dump ignores unknown patterns)
 *
 * On success every SourceFilterSchema gets:
 *
 *   .nspname         – bare name as stored in pg_namespace (canonical)
 *   .restoreListName – quote_ident(nspname) ready for pg_dump/pg_restore args
 *
 * And every SourceFilterTable gets its .nspname / .relname overwritten with
 * the canonical forms from pg_namespace / pg_class.
 *
 * The function is idempotent: if filters->normalized is already true it
 * returns immediately.  It must be called before prepareFilters() pushes
 * names into PostgreSQL temp tables, and before pg_dump_db() builds its
 * --schema / --exclude-schema argument list.
 */
bool
filters_validate_and_normalize(PGSQL *pgsql, SourceFilters *filters)
{
	if (filters->normalized)
	{
		return true;
	}

	int exactSchemas = filters->includeOnlySchemaList.count +
					   filters->excludeSchemaList.count;

	int exactTables = filters->includeOnlyTableList.count +
					  filters->excludeTableList.count +
					  filters->excludeTableDataList.count +
					  filters->excludeIndexList.count;

	int patternSchemas = filters->includeOnlySchemaPatternList.count +
						 filters->excludeSchemaPatternList.count;

	int patternTables = filters->includeOnlyTablePatternList.count +
						filters->excludeTablePatternList.count +
						filters->excludeTableDataPatternList.count +
						filters->excludeIndexPatternList.count;

	if (exactSchemas == 0 && exactTables == 0 &&
		patternSchemas == 0 && patternTables == 0)
	{
		filters->normalized = true;
		return true;
	}

	/*
	 * Pre-initialize every schema's restoreListName with a synthetic
	 * double-quoted form so that exclude entries which are not found in the
	 * catalog still produce a valid (if harmless) pg_dump argument instead of
	 * an empty string.  The catalog query below will overwrite this with the
	 * proper quote_ident() output for schemas that do exist.
	 */
	SourceFilterSchemaList *allSchemaLists[2] = {
		&filters->includeOnlySchemaList,
		&filters->excludeSchemaList
	};

	for (int li = 0; li < 2; li++)
	{
		for (int i = 0; i < allSchemaLists[li]->count; i++)
		{
			SourceFilterSchema *schema = &allSchemaLists[li]->array[i];

			sformat(schema->restoreListName,
					sizeof(schema->restoreListName),
					"\"%s\"", schema->nspname);
		}
	}

	PQExpBuffer query = createPQExpBuffer();

	if (query == NULL)
	{
		log_error(ALLOCATION_FAILED_ERROR);
		return false;
	}

	bool firstBranch = true;

	/*
	 * Schema branch: resolve every schema name via to_regnamespace().
	 * The user may write either a bare name (case-insensitive, PostgreSQL
	 * will fold to lowercase) or a double-quoted name (case-sensitive).
	 *
	 * The is_include_only column is true for includeOnlySchemaList entries
	 * (li == 0) and false for excludeSchemaList entries (li == 1).
	 */
	if (exactSchemas > 0)
	{
		appendPQExpBufferStr(query,
							 "SELECT 'schema'::text AS kind,"
							 " v.input,"
							 " v.is_include_only,"
							 " n.nspname,"
							 " NULL::name AS relname,"
							 " quote_ident(n.nspname) AS quoted_nspname,"
							 " NULL::text AS quoted_relname"
							 " FROM (VALUES ");

		bool first = true;

		SourceFilterSchemaList *schemaLists[2] = {
			&filters->includeOnlySchemaList,
			&filters->excludeSchemaList
		};

		for (int li = 0; li < 2; li++)
		{
			const char *boolLit = (li == 0) ? "true" : "false";

			for (int i = 0; i < schemaLists[li]->count; i++)
			{
				if (!first)
				{
					appendPQExpBufferChar(query, ',');
				}

				appendPQExpBufferChar(query, '(');
				appendStringLiteralPub(query, schemaLists[li]->array[i].nspname);
				appendPQExpBuffer(query, ",%s", boolLit);
				appendPQExpBufferChar(query, ')');
				first = false;
			}
		}

		appendPQExpBufferStr(query,
							 ") AS v(input, is_include_only)"
							 " LEFT JOIN pg_namespace n"
							 " ON n.oid = to_regnamespace(v.input)");

		firstBranch = false;
	}

	/*
	 * Table branch: resolve every schema.table name via to_regclass().
	 * We reconstruct a double-quoted "nspname"."relname" key from the already
	 * quote-stripped fields stored by parse_filter_quoted_table_name().  This
	 * correctly round-trips even names that contain internal double-quote
	 * characters because parse_filter_quoted_table_name() preserves the "" SQL
	 * escaping when it strips the outer quotes.
	 *
	 * The is_include_only column is true only for includeOnlyTableList (li == 0).
	 */
	if (exactTables > 0)
	{
		if (!firstBranch)
		{
			appendPQExpBufferStr(query, " UNION ALL ");
		}

		appendPQExpBufferStr(query,
							 "SELECT 'table'::text AS kind,"
							 " v.input,"
							 " v.is_include_only,"
							 " n.nspname,"
							 " c.relname,"
							 " quote_ident(n.nspname) AS quoted_nspname,"
							 " quote_ident(c.relname) AS quoted_relname"
							 " FROM (VALUES ");

		bool first = true;

		SourceFilterTableList *tableLists[4] = {
			&filters->includeOnlyTableList,
			&filters->excludeTableList,
			&filters->excludeTableDataList,
			&filters->excludeIndexList
		};

		for (int li = 0; li < 4; li++)
		{
			const char *boolLit = (li == 0) ? "true" : "false";

			for (int i = 0; i < tableLists[li]->count; i++)
			{
				SourceFilterTable *table = &tableLists[li]->array[i];

				char tableInput[PG_NAMEDATALEN_FQ];

				sformat(tableInput, sizeof(tableInput), "\"%s\".\"%s\"",
						table->nspname, table->relname);

				if (!first)
				{
					appendPQExpBufferChar(query, ',');
				}

				appendPQExpBufferChar(query, '(');
				appendStringLiteralPub(query, tableInput);
				appendPQExpBuffer(query, ",%s", boolLit);
				appendPQExpBufferChar(query, ')');
				first = false;
			}
		}

		appendPQExpBufferStr(query,
							 ") AS v(input, is_include_only)"
							 " LEFT JOIN pg_class c"
							 " ON c.oid = to_regclass(v.input)"
							 " LEFT JOIN pg_namespace n"
							 " ON n.oid = c.relnamespace");
	}

	if (exactSchemas > 0 || exactTables > 0)
	{
		FilterNormalizeContext context = {
			.filters = filters,
			.parsedOk = true,
			.errorCount = 0
		};

		bool ok = pgsql_execute_with_params(pgsql, query->data, 0, NULL, NULL,
											&context, &parseFilterNormalize);

		destroyPQExpBuffer(query);

		if (!ok || !context.parsedOk || context.errorCount > 0)
		{
			log_error("Failed to validate filter names against source catalogs");
			return false;
		}
	}
	else
	{
		destroyPQExpBuffer(query);
	}

	filters->normalized = true;

	return true;
}
