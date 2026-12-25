/*
   Copyright 2012-2026 Marco De Salvo

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

using RDFSharp.Model;
using RDFSharp.Store;
using System;
using System.Collections.Generic;
using System.Data;
using System.Data.SQLite;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.SQLite
{
    /// <summary>
    /// RDFSQLiteStore represents a store backed on SQLite engine
    /// </summary>
#if NET8_0_OR_GREATER
    public sealed class RDFSQLiteStore : RDFStore, IDisposable, IAsyncDisposable
#else
    public sealed class RDFSQLiteStore : RDFStore, IDisposable
#endif
    {
        #region Properties
        /// <summary>
        /// Count of the SQLite database quadruples (-1 in case of errors)
        /// </summary>
        public override long QuadruplesCount
            => GetQuadruplesCountAsync().GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronous count of the SQLite database quadruples (-1 in case of errors)
        /// </summary>
        public override Task<long> QuadruplesCountAsync
            => GetQuadruplesCountAsync();

        /// <summary>
        /// Connection string to the SQLite database
        /// </summary>
        /// <remarks>A new pooled connection is opened for each operation so that the store is safe to use concurrently.</remarks>
        private readonly string ConnectionString;

        /// <summary>
        /// Options customizing the behaviour of the store
        /// </summary>
        private readonly RDFSQLiteStoreOptions Options;

        /// <summary>
        /// Flag indicating that the SQLite store instance has already been disposed
        /// </summary>
        private bool Disposed { get; set; }
        #endregion

        #region Ctors
        /// <summary>
        /// Default-ctor to build a SQLite store instance (with eventual options)
        /// </summary>
        public RDFSQLiteStore(string sqliteConnectionString, RDFSQLiteStoreOptions sqliteStoreOptions=null)
        {
            #region Guards
            //A blank connection string addresses no database so the store is refused before any I/O
            if (string.IsNullOrWhiteSpace(sqliteConnectionString))
                throw new RDFStoreException("Cannot connect to SQLite store because: given \"sqliteConnectionString\" parameter is null or empty.");
            #endregion

            //Callers that give no options get the default timeouts
            Options = sqliteStoreOptions ?? new RDFSQLiteStoreOptions();

            //Schema initialization and identity computation fail together as a store creation error
            try
            {
                //The manager creates the database file and the Quadruples table when they are missing
                RDFSQLiteStoreManager sqliteStoreManager = new RDFSQLiteStoreManager(sqliteConnectionString);

                //Initialization runs once here so that every later operation can assume the table exists
                sqliteStoreManager.InitializeDatabaseAndTableAsync().GetAwaiter().GetResult();

                //Identifies the provider of the store among the RDFSharp store types
                StoreType = "SQLITE";

                //Must be assigned before StoreID because ToString reads it to describe the database
                ConnectionString = sqliteConnectionString;

                //The same database always hashes to the same identity
                StoreID = RDFModelUtilities.CreateHash(ToString());

                //Dispose reads the flag to release the store only once
                Disposed = false;
            }
            catch (Exception ex)
            {
                //Driver and IO failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot create SQLite store because: " + ex.Message, ex);
            }
        }

        /// <summary>
        /// Destroys the SQLite store instance
        /// </summary>
        ~RDFSQLiteStore()
            => Dispose(false);
        #endregion

        #region Interfaces
        /// <summary>
        /// Gives the string representation of the SQLite store
        /// </summary>
        public override string ToString()
        {
            //The data source is read from the connection string because no connection is kept open
            string dataSource = new SQLiteConnectionStringBuilder(ConnectionString).DataSource;

            //SQLite has no server so the file path stands for both server and database in the store identity
            return $"{base.ToString()}|SERVER={dataSource};DATABASE={dataSource}";
        }

        /// <summary>
        /// Disposes the SQLite store instance
        /// </summary>
        public void Dispose()
        {
            //The store keeps no connection of its own, so disposing it only marks it as released
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);
        }

#if NET8_0_OR_GREATER
        /// <summary>
        /// Asynchronously disposes the SQLite store (IAsyncDisposable)
        /// </summary>
        ValueTask IAsyncDisposable.DisposeAsync()
        {
            //The store keeps no connection of its own, so disposing it only marks it as released
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);
            return ValueTask.CompletedTask;
        }
#endif

        /// <summary>
        /// Releases the resources of the SQLite store instance
        /// </summary>
        private void Dispose(bool disposing)
            => Disposed = true;
        #endregion

        #region Methods

        #region Add
        /// <summary>
        /// Merges the given graph into the store
        /// </summary>
        public override RDFStore MergeGraph(RDFGraph graph)
            => MergeGraphAsync(graph).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously merges the given graph into the store
        /// </summary>
        public override async Task<RDFStore> MergeGraphAsync(RDFGraph graph)
        {
            //A null graph is a no-op so that callers can merge optional graphs without checking them
            if (graph != null)
            {
                //The context of the graph labels every quadruple that is generated from its triples
                RDFContext graphContext = new RDFContext(graph.Context);

                //Every call works on its own connection so that concurrent callers never share one
                SQLiteConnection connection = new SQLiteConnection(ConnectionString);

                //Stays null until the transaction is opened so that the catch knows whether a rollback is due
                SQLiteTransaction transaction = null;

                try
                {
                    //Opening fails when the database is unreachable and the catch reports it
                    await connection.OpenAsync();

                    //Ignoring the quadruples that are already stored makes merging the same graph twice harmless
#if NET8_0_OR_GREATER
                    await
#endif
                    using (SQLiteCommand insertCommand = new SQLiteCommand(
                        "INSERT OR IGNORE INTO Quadruples(QuadrupleID, TripleFlavor, Context, ContextID, Subject, SubjectID, Predicate, PredicateID, Object, ObjectID) VALUES (@QID, @TFV, @CTX, @CTXID, @SUBJ, @SUBJID, @PRED, @PREDID, @OBJ, @OBJID)",
                        connection))
                    {
                        //A stalled insert is abandoned once the insert timeout of the store options expires
                        insertCommand.CommandTimeout = Options.InsertTimeout;

                        //Typed parameters keep RDF terms out of the SQL text so that quotes in them cannot break the statement
                        insertCommand.Parameters.Add(new SQLiteParameter("QID", DbType.Int64));
                        insertCommand.Parameters.Add(new SQLiteParameter("TFV", DbType.Int32));
                        insertCommand.Parameters.Add(new SQLiteParameter("CTX", DbType.String));
                        insertCommand.Parameters.Add(new SQLiteParameter("CTXID", DbType.Int64));
                        insertCommand.Parameters.Add(new SQLiteParameter("SUBJ", DbType.String));
                        insertCommand.Parameters.Add(new SQLiteParameter("SUBJID", DbType.Int64));
                        insertCommand.Parameters.Add(new SQLiteParameter("PRED", DbType.String));
                        insertCommand.Parameters.Add(new SQLiteParameter("PREDID", DbType.Int64));
                        insertCommand.Parameters.Add(new SQLiteParameter("OBJ", DbType.String));
                        insertCommand.Parameters.Add(new SQLiteParameter("OBJID", DbType.Int64));

                        //The statement is compiled once so that the per-triple executions skip parsing it again
#if NET8_0_OR_GREATER
                        await insertCommand.PrepareAsync();
#else
                        insertCommand.Prepare();
#endif

                        //All the inserts of the graph commit together or not at all
#if NET8_0_OR_GREATER
                        transaction = (SQLiteTransaction)await connection.BeginTransactionAsync();
#else
                        transaction = connection.BeginTransaction();
#endif

                        //The command must join the transaction explicitly or its inserts would commit on their own
                        insertCommand.Transaction = transaction;

                        foreach (RDFTriple triple in graph)
                        {
                            //The ID columns carry the hashes that the indexes serve while the plain columns keep the RDF values for reading them back
                            insertCommand.Parameters["QID"].Value = RDFModelUtilities.CreateHash($"{graphContext} {triple.Subject} {triple.Predicate} {triple.Object}");
                            insertCommand.Parameters["TFV"].Value = triple.TripleFlavor;
                            insertCommand.Parameters["CTX"].Value = graphContext.ToString();
                            insertCommand.Parameters["CTXID"].Value = graphContext.PatternMemberID;
                            insertCommand.Parameters["SUBJ"].Value = triple.Subject.ToString();
                            insertCommand.Parameters["SUBJID"].Value = triple.Subject.PatternMemberID;
                            insertCommand.Parameters["PRED"].Value = triple.Predicate.ToString();
                            insertCommand.Parameters["PREDID"].Value = triple.Predicate.PatternMemberID;
                            insertCommand.Parameters["OBJ"].Value = triple.Object.ToString();
                            insertCommand.Parameters["OBJID"].Value = triple.Object.PatternMemberID;

                            //Each triple re-executes the prepared statement within the shared transaction
                            await insertCommand.ExecuteNonQueryAsync();
                        }

                        //Makes the whole graph visible at once
#if NET8_0_OR_GREATER
                        await transaction.CommitAsync();
#else
                        transaction.Commit();
#endif
                    }
                }
                catch (Exception ex)
                {
                    //A failure midway must not leave a partial graph in the store so the inserts done so far are undone
                    if (transaction != null)
#if NET8_0_OR_GREATER
                        await transaction.RollbackAsync();
#else
                        transaction.Rollback();
#endif

                    //Driver failures are surfaced as the store's own exception type
                    throw new RDFStoreException("Cannot insert data into SQLite store because: " + ex.Message, ex);
                }
                finally
                {
                    //The connection returns to the pool on the success and the failure path alike
#if NET8_0_OR_GREATER
                    await connection.CloseAsync();
                    await connection.DisposeAsync();
#else
                    connection.Close();
                    connection.Dispose();
#endif
                }
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }

        /// <summary>
        /// Adds the given quadruple to the store
        /// </summary>
        public override RDFStore AddQuadruple(RDFQuadruple quadruple)
            => AddQuadrupleAsync(quadruple).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously adds the given quadruple to the store
        /// </summary>
        public override async Task<RDFStore> AddQuadrupleAsync(RDFQuadruple quadruple)
        {
            //A null quadruple is a no-op so that callers can add optional quadruples without checking them
            if (quadruple != null)
            {
                //Every call works on its own connection so that concurrent callers never share one
                SQLiteConnection connection = new SQLiteConnection(ConnectionString);

                //Stays null until the transaction is opened so that the catch knows whether a rollback is due
                SQLiteTransaction transaction = null;

                try
                {
                    //Opening fails when the database is unreachable and the catch reports it
                    await connection.OpenAsync();

                    //Ignoring a quadruple that is already stored makes adding it twice harmless
#if NET8_0_OR_GREATER
                    await
#endif
                    using (SQLiteCommand insertCommand = new SQLiteCommand(
                        "INSERT OR IGNORE INTO Quadruples(QuadrupleID, TripleFlavor, Context, ContextID, Subject, SubjectID, Predicate, PredicateID, Object, ObjectID) VALUES (@QID, @TFV, @CTX, @CTXID, @SUBJ, @SUBJID, @PRED, @PREDID, @OBJ, @OBJID)",
                        connection))
                    {
                        //A stalled insert is abandoned once the insert timeout of the store options expires
                        insertCommand.CommandTimeout = Options.InsertTimeout;

                        //Typed parameters keep RDF terms out of the SQL text so that quotes in them cannot break the statement
                        insertCommand.Parameters.Add(new SQLiteParameter("QID", DbType.Int64));
                        insertCommand.Parameters.Add(new SQLiteParameter("TFV", DbType.Int32));
                        insertCommand.Parameters.Add(new SQLiteParameter("CTX", DbType.String));
                        insertCommand.Parameters.Add(new SQLiteParameter("CTXID", DbType.Int64));
                        insertCommand.Parameters.Add(new SQLiteParameter("SUBJ", DbType.String));
                        insertCommand.Parameters.Add(new SQLiteParameter("SUBJID", DbType.Int64));
                        insertCommand.Parameters.Add(new SQLiteParameter("PRED", DbType.String));
                        insertCommand.Parameters.Add(new SQLiteParameter("PREDID", DbType.Int64));
                        insertCommand.Parameters.Add(new SQLiteParameter("OBJ", DbType.String));
                        insertCommand.Parameters.Add(new SQLiteParameter("OBJID", DbType.Int64));

                        //The ID columns carry the hashes that the indexes serve while the plain columns keep the RDF values for reading them back
                        insertCommand.Parameters["QID"].Value = quadruple.QuadrupleID;
                        insertCommand.Parameters["TFV"].Value = quadruple.TripleFlavor;
                        insertCommand.Parameters["CTX"].Value = quadruple.Context.ToString();
                        insertCommand.Parameters["CTXID"].Value = quadruple.Context.PatternMemberID;
                        insertCommand.Parameters["SUBJ"].Value = quadruple.Subject.ToString();
                        insertCommand.Parameters["SUBJID"].Value = quadruple.Subject.PatternMemberID;
                        insertCommand.Parameters["PRED"].Value = quadruple.Predicate.ToString();
                        insertCommand.Parameters["PREDID"].Value = quadruple.Predicate.PatternMemberID;
                        insertCommand.Parameters["OBJ"].Value = quadruple.Object.ToString();
                        insertCommand.Parameters["OBJID"].Value = quadruple.Object.PatternMemberID;

                        //The statement is compiled before any change is attempted so that a malformed one fails early
#if NET8_0_OR_GREATER
                        await insertCommand.PrepareAsync();
#else
                        insertCommand.Prepare();
#endif

                        //The insert is atomic so that a failure leaves the store untouched
#if NET8_0_OR_GREATER
                        transaction = (SQLiteTransaction)await connection.BeginTransactionAsync();
#else
                        transaction = connection.BeginTransaction();
#endif

                        //The command must join the transaction explicitly or its insert would commit on its own
                        insertCommand.Transaction = transaction;

                        //Stores the quadruple unless the same one is already there
                        await insertCommand.ExecuteNonQueryAsync();

                        //Other connections see the added quadruples only from this commit on
#if NET8_0_OR_GREATER
                        await transaction.CommitAsync();
#else
                        transaction.Commit();
#endif
                    }
                }
                catch (Exception ex)
                {
                    //A failed insert must leave the store untouched so the open transaction is undone
                    if (transaction != null)
#if NET8_0_OR_GREATER
                        await transaction.RollbackAsync();
#else
                        transaction.Rollback();
#endif

                    //Driver failures are surfaced as the store's own exception type
                    throw new RDFStoreException("Cannot insert data into SQLite store because: " + ex.Message, ex);
                }
                finally
                {
                    //The connection returns to the pool on the success and the failure path alike
#if NET8_0_OR_GREATER
                    await connection.CloseAsync();
                    await connection.DisposeAsync();
#else
                    connection.Close();
                    connection.Dispose();
#endif
                }
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }
        #endregion

        #region Remove
        /// <summary>
        /// Removes the given quadruple from the store
        /// </summary>
        public override RDFStore RemoveQuadruple(RDFQuadruple quadruple)
            => RemoveQuadrupleAsync(quadruple).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously removes the given quadruple from the store
        /// </summary>
        public override async Task<RDFStore> RemoveQuadrupleAsync(RDFQuadruple quadruple)
        {
            //A null quadruple is a no-op so that callers can remove optional quadruples without checking them
            if (quadruple != null)
            {
                //Every call works on its own connection so that concurrent callers never share one
                SQLiteConnection connection = new SQLiteConnection(ConnectionString);

                //Stays null until the transaction is opened so that the catch knows whether a rollback is due
                SQLiteTransaction transaction = null;

                try
                {
                    //Opening fails when the database is unreachable and the catch reports it
                    await connection.OpenAsync();

                    //The quadruple ID is the primary key so exactly the given quadruple is deleted
#if NET8_0_OR_GREATER
                    await
#endif
                    using (SQLiteCommand deleteCommand = new SQLiteCommand("DELETE FROM Quadruples WHERE QuadrupleID = @QID", connection))
                    {
                        //A stalled delete is abandoned once the delete timeout of the store options expires
                        deleteCommand.CommandTimeout = Options.DeleteTimeout;

                        //A typed parameter keeps the key out of the SQL text
                        deleteCommand.Parameters.Add(new SQLiteParameter("QID", DbType.Int64));
                        deleteCommand.Parameters["QID"].Value = quadruple.QuadrupleID;

                        //The statement is compiled before any change is attempted so that a malformed one fails early
#if NET8_0_OR_GREATER
                        await deleteCommand.PrepareAsync();
#else
                        deleteCommand.Prepare();
#endif

                        //The delete is atomic so that a failure leaves the store untouched
#if NET8_0_OR_GREATER
                        transaction = (SQLiteTransaction)await connection.BeginTransactionAsync();
#else
                        transaction = connection.BeginTransaction();
#endif

                        //The command must join the transaction explicitly or its delete would commit on its own
                        deleteCommand.Transaction = transaction;

                        //Deletes the quadruple when it is stored and does nothing otherwise
                        await deleteCommand.ExecuteNonQueryAsync();

                        //Other connections stop seeing the removed quadruples only from this commit on
#if NET8_0_OR_GREATER
                        await transaction.CommitAsync();
#else
                        transaction.Commit();
#endif
                    }
                }
                catch (Exception ex)
                {
                    //A failed delete must leave the store untouched so the open transaction is undone
                    if (transaction != null)
#if NET8_0_OR_GREATER
                        await transaction.RollbackAsync();
#else
                        transaction.Rollback();
#endif

                    //Driver failures are surfaced as the store's own exception type
                    throw new RDFStoreException("Cannot delete data from SQLite store because: " + ex.Message, ex);
                }
                finally
                {
                    //The connection returns to the pool on the success and the failure path alike
#if NET8_0_OR_GREATER
                    await connection.CloseAsync();
                    await connection.DisposeAsync();
#else
                    connection.Close();
                    connection.Dispose();
#endif
                }
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }

        /// <summary>
        /// Removes the quadruples which satisfy the given combination of CSPOL accessors (null values are handled as wildcards)
        /// </summary>
        /// <exception cref="RDFStoreException">Thrown when both Object and Literal are given</exception>
        public override RDFStore RemoveQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => RemoveQuadruplesAsync(c, s, p, o, l).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously removes the quadruples which satisfy the given combination of CSPOL accessors (null values are handled as wildcards)
        /// </summary>
        /// <exception cref="RDFStoreException">Thrown when both Object and Literal are given</exception>
        public override async Task<RDFStore> RemoveQuadruplesAsync(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
        {
            #region Guards
            //Object and literal are alternative values of the same position so a pattern cannot carry both
            if (o != null && l != null)
                throw new RDFStoreException("Cannot access a store when both object and literals are given: they must be mutually exclusive!");
            #endregion

            //Every call works on its own connection so that concurrent callers never share one
            SQLiteConnection connection = new SQLiteConnection(ConnectionString);

            //Stays null until the transaction is opened so that the catch knows whether a rollback is due
            SQLiteTransaction transaction = null;

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //The command text is composed later from the accessors that are given
#if NET8_0_OR_GREATER
                await
#endif
                using (SQLiteCommand deleteCommand = new SQLiteCommand(connection))
                {
                    //A stalled delete is abandoned once the delete timeout of the store options expires
                    deleteCommand.CommandTimeout = Options.DeleteTimeout;

                    //The WHERE clause and its parameters follow the CSPOL accessors that are not null
                    PrepareSelectDeleteCommand(deleteCommand, "DELETE FROM Quadruples", c, s, p, o, l);

                    //The statement is compiled before any change is attempted so that a malformed one fails early
#if NET8_0_OR_GREATER
                    await deleteCommand.PrepareAsync();
#else
                    deleteCommand.Prepare();
#endif

                    //The delete is atomic so that a failure leaves the store untouched
#if NET8_0_OR_GREATER
                    transaction = (SQLiteTransaction)await connection.BeginTransactionAsync();
#else
                    transaction = connection.BeginTransaction();
#endif

                    //The command must join the transaction explicitly or its delete would commit on its own
                    deleteCommand.Transaction = transaction;

                    //No match is not an error: removing nothing leaves the store as requested
                    await deleteCommand.ExecuteNonQueryAsync();

                    //Other connections stop seeing the removed quadruples only from this commit on
#if NET8_0_OR_GREATER
                    await transaction.CommitAsync();
#else
                    transaction.Commit();
#endif
                }
            }
            catch (Exception ex)
            {
                //A failed delete must leave the store untouched so the open transaction is undone
                if (transaction != null)
#if NET8_0_OR_GREATER
                    await transaction.RollbackAsync();
#else
                    transaction.Rollback();
#endif

                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot delete data from SQLite store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
#if NET8_0_OR_GREATER
                await connection.CloseAsync();
                await connection.DisposeAsync();
#else
                connection.Close();
                connection.Dispose();
#endif
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }

        /// <summary>
        /// Clears the quadruples of the store
        /// </summary>
        public override void ClearQuadruples()
            => ClearQuadruplesAsync().GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously clears the quadruples of the store
        /// </summary>
        public override async Task ClearQuadruplesAsync()
        {
            //Every call works on its own connection so that concurrent callers never share one
            SQLiteConnection connection = new SQLiteConnection(ConnectionString);

            //Stays null until the transaction is opened so that the catch knows whether a rollback is due
            SQLiteTransaction transaction = null;

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //Without a WHERE clause the delete empties the whole Quadruples table
#if NET8_0_OR_GREATER
                await
#endif
                using (SQLiteCommand deleteCommand = new SQLiteCommand("DELETE FROM Quadruples", connection))
                {
                    //A stalled delete is abandoned once the delete timeout of the store options expires
                    deleteCommand.CommandTimeout = Options.DeleteTimeout;

                    //The statement is compiled before any change is attempted so that a malformed one fails early
#if NET8_0_OR_GREATER
                    await deleteCommand.PrepareAsync();
#else
                    deleteCommand.Prepare();
#endif

                    //The clear is atomic so that a failure never leaves the store half emptied
#if NET8_0_OR_GREATER
                    transaction = (SQLiteTransaction)await connection.BeginTransactionAsync();
#else
                    transaction = connection.BeginTransaction();
#endif

                    //The command must join the transaction explicitly or its delete would commit on its own
                    deleteCommand.Transaction = transaction;

                    //An already empty store is cleared without error
                    await deleteCommand.ExecuteNonQueryAsync();

                    //Other connections find the store empty only from this commit on
#if NET8_0_OR_GREATER
                    await transaction.CommitAsync();
#else
                    transaction.Commit();
#endif
                }
            }
            catch (Exception ex)
            {
                //A failed clear must leave the store untouched so the open transaction is undone
                if (transaction != null)
#if NET8_0_OR_GREATER
                    await transaction.RollbackAsync();
#else
                    transaction.Rollback();
#endif

                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot delete data from SQLite store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
#if NET8_0_OR_GREATER
                await connection.CloseAsync();
                await connection.DisposeAsync();
#else
                connection.Close();
                connection.Dispose();
#endif
            }
        }
        #endregion

        #region Select
        /// <summary>
        /// Checks if the given quadruple is found in the store
        /// </summary>
        public override bool ContainsQuadruple(RDFQuadruple quadruple)
            => ContainsQuadrupleAsync(quadruple).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously checks if the given quadruple is found in the store
        /// </summary>
        public override async Task<bool> ContainsQuadrupleAsync(RDFQuadruple quadruple)
        {
            //A null quadruple cannot be stored so it is never contained
            if (quadruple == null)
                return false;

            //Every call works on its own connection so that concurrent callers never share one
            SQLiteConnection connection = new SQLiteConnection(ConnectionString);

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //The EXISTS probe stops at the first match on the primary key instead of counting rows
#if NET8_0_OR_GREATER
                await
#endif
                using (SQLiteCommand selectCommand = new SQLiteCommand("SELECT EXISTS(SELECT 1 FROM Quadruples WHERE QuadrupleID = @QID)", connection))
                {
                    //A stalled read is abandoned once the select timeout of the store options expires
                    selectCommand.CommandTimeout = Options.SelectTimeout;

                    //A typed parameter keeps the key out of the SQL text
                    selectCommand.Parameters.Add(new SQLiteParameter("QID", DbType.Int64));
                    selectCommand.Parameters["QID"].Value = quadruple.QuadrupleID;

                    //The statement is compiled before it runs so that a malformed one fails early
#if NET8_0_OR_GREATER
                    await selectCommand.PrepareAsync();
#else
                    selectCommand.Prepare();
#endif

                    //The probe yields 1 when a row carries the quadruple ID and 0 otherwise
                    int existsFlag = int.Parse((await selectCommand.ExecuteScalarAsync()).ToString());

                    return existsFlag == 1;
                }
            }
            catch (Exception ex)
            {
                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot read data from SQLite store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
#if NET8_0_OR_GREATER
                await connection.CloseAsync();
                await connection.DisposeAsync();
#else
                connection.Close();
                connection.Dispose();
#endif
            }
        }

        /// <summary>
        /// Selects the quadruples which satisfy the given combination of CSPOL accessors (null values are handled as wildcards)
        /// </summary>
        /// <exception cref="RDFStoreException">Thrown when both Object and Literal are given</exception>
        public override List<RDFQuadruple> SelectQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => SelectQuadruplesAsync(c, s, p, o, l).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously selects the quadruples which satisfy the given combination of CSPOL accessors (null values are handled as wildcards)
        /// </summary>
        /// <exception cref="RDFStoreException">Thrown when both Object and Literal are given</exception>
        public override async Task<List<RDFQuadruple>> SelectQuadruplesAsync(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
        {
            #region Guards
            //Object and literal are alternative values of the same position so a pattern cannot carry both
            if (o != null && l != null)
                throw new RDFStoreException("Cannot access a store when both object and literals are given: they must be mutually exclusive!");
            #endregion

            //Collects the matching quadruples in the order that the database returns them
            List<RDFQuadruple> selectedQuadruples = new List<RDFQuadruple>();

            //Every call works on its own connection so that concurrent callers never share one
            SQLiteConnection connection = new SQLiteConnection(ConnectionString);

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //The command text is composed later from the accessors that are given
#if NET8_0_OR_GREATER
                await
#endif
                using (SQLiteCommand selectCommand = new SQLiteCommand(connection))
                {
                    //A stalled read is abandoned once the select timeout of the store options expires
                    selectCommand.CommandTimeout = Options.SelectTimeout;

                    //The columns are listed in the order that ParseQuadruple reads them (flavor, context, subject, predicate, object)
                    PrepareSelectDeleteCommand(selectCommand, "SELECT TripleFlavor, Context, Subject, Predicate, Object FROM Quadruples", c, s, p, o, l);

                    //The reader is released as soon as the rows are consumed so that the connection can close
#if NET8_0_OR_GREATER
                    await
#endif
                    using (SQLiteDataReader quadrupleReader = (SQLiteDataReader)await selectCommand.ExecuteReaderAsync(CommandBehavior.Default))
                    {
                        //Every row is turned back into a quadruple by the RDFSharp parser
                        while (await quadrupleReader.ReadAsync())
                            selectedQuadruples.Add(RDFStoreUtilities.ParseQuadruple(quadrupleReader));
                    }
                }
            }
            catch (Exception ex)
            {
                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot read data from SQLite store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
#if NET8_0_OR_GREATER
                await connection.CloseAsync();
                await connection.DisposeAsync();
#else
                connection.Close();
                connection.Dispose();
#endif
            }

            return selectedQuadruples;
        }

        /// <summary>
        /// Asynchronously counts the SQLite database quadruples
        /// </summary>
        private async Task<long> GetQuadruplesCountAsync()
        {
            //Every call works on its own connection so that concurrent callers never share one
            SQLiteConnection connection = new SQLiteConnection(ConnectionString);

            try
            {
                //Opening fails when the database is unreachable and the catch reports it as -1
                await connection.OpenAsync();

                //Counting every row of the Quadruples table gives the size of the store
#if NET8_0_OR_GREATER
                await
#endif
                using (SQLiteCommand selectCommand = new SQLiteCommand("SELECT COUNT(*) FROM Quadruples", connection))
                {
                    //A stalled read is abandoned once the select timeout of the store options expires
                    selectCommand.CommandTimeout = Options.SelectTimeout;

                    //The driver returns the count as an object that is parsed back to a number
                    long quadruplesCount = long.Parse((await selectCommand.ExecuteScalarAsync()).ToString());

                    return quadruplesCount;
                }
            }
            catch
            {
                //The documented contract of the count is -1 in case of errors
                return -1;
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
#if NET8_0_OR_GREATER
                await connection.CloseAsync();
                await connection.DisposeAsync();
#else
                connection.Close();
                connection.Dispose();
#endif
            }
        }
#endregion

        #region Optimize
        /// <summary>
        /// Asynchronously executes a special command to optimize SQLite store
        /// </summary>
        public async Task OptimizeAsync()
        {
            //Every call works on its own connection so that concurrent callers never share one
            SQLiteConnection connection = new SQLiteConnection(ConnectionString);

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //VACUUM rebuilds the database file to reclaim the space of the deleted quadruples
#if NET8_0_OR_GREATER
                await
#endif
                using (SQLiteCommand optimizeCommand = new SQLiteCommand("VACUUM", connection))
                {
                    //The file shrinks back to the size of the quadruples still stored
                    await optimizeCommand.ExecuteNonQueryAsync();
                }
            }
            catch (Exception ex)
            {
                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot optimize SQLite store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
#if NET8_0_OR_GREATER
                await connection.CloseAsync();
                await connection.DisposeAsync();
#else
                connection.Close();
                connection.Dispose();
#endif
            }
        }
        #endregion

        #region Utilities
        /// <summary>
        /// Composes the WHERE clause and the parameters of the command from the given CSPOL accessors
        /// </summary>
        private static void PrepareSelectDeleteCommand(SQLiteCommand command, string baseSql, RDFContext c, RDFResource s, RDFResource p, RDFResource o, RDFLiteral l)
        {
            //Collects one condition per accessor that is given so that they can be combined with AND
            List<string> conditions = new List<string>();

            if (c != null)
            {
                //The ContextID hash is compared so that the index on it serves the lookup
                conditions.Add("ContextID = @CTXID");
                command.Parameters.Add(new SQLiteParameter("CTXID", DbType.Int64));
                command.Parameters["CTXID"].Value = c.PatternMemberID;
            }

            if (s != null)
            {
                //The SubjectID hash is compared so that the index on it serves the lookup
                conditions.Add("SubjectID = @SUBJID");
                command.Parameters.Add(new SQLiteParameter("SUBJID", DbType.Int64));
                command.Parameters["SUBJID"].Value = s.PatternMemberID;
            }

            if (p != null)
            {
                //The PredicateID hash is compared so that the index on it serves the lookup
                conditions.Add("PredicateID = @PREDID");
                command.Parameters.Add(new SQLiteParameter("PREDID", DbType.Int64));
                command.Parameters["PREDID"].Value = p.PatternMemberID;
            }

            if (o != null)
            {
                //The ObjectID hash is compared so that the index on it serves the lookup
                conditions.Add("ObjectID = @OBJID");
                command.Parameters.Add(new SQLiteParameter("OBJID", DbType.Int64));
                command.Parameters["OBJID"].Value = o.PatternMemberID;

                //Only SPO quadruples carry a resource as object so literal-valued ones are excluded
                conditions.Add("TripleFlavor = @TFV");
                command.Parameters.Add(new SQLiteParameter("TFV", DbType.Int32));
                command.Parameters["TFV"].Value = (int)RDFModelEnums.RDFTripleFlavors.SPO;
            }

            if (l != null)
            {
                //The ObjectID hash is compared so that the index on it serves the lookup
                conditions.Add("ObjectID = @OBJID");
                command.Parameters.Add(new SQLiteParameter("OBJID", DbType.Int64));
                command.Parameters["OBJID"].Value = l.PatternMemberID;

                //Only SPL quadruples carry a literal as object so resource-valued ones are excluded
                conditions.Add("TripleFlavor = @TFV");
                command.Parameters.Add(new SQLiteParameter("TFV", DbType.Int32));
                command.Parameters["TFV"].Value = (int)RDFModelEnums.RDFTripleFlavors.SPL;
            }

            //Without any accessor the base statement applies to the whole table
            command.CommandText = conditions.Count > 0
                ? $"{baseSql} WHERE {string.Join(" AND ", conditions)}"
                : baseSql;
        }
        #endregion

        #endregion
    }
}