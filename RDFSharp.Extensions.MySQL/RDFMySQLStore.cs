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

using MySql.Data.MySqlClient;
using RDFSharp.Model;
using RDFSharp.Store;
using System;
using System.Collections.Generic;
using System.Data;
using System.Threading;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.MySQL
{
    /// <summary>
    /// RDFMySQLStore represents a store backed on MySQL engine
    /// </summary>
    #if NET8_0_OR_GREATER
    public sealed class RDFMySQLStore : RDFStore, IDisposable, IAsyncDisposable
    #else
    public sealed class RDFMySQLStore : RDFStore, IDisposable
    #endif
    {
        #region Properties
        /// <summary>
        /// Count of the MySQL database quadruples (-1 in case of errors)
        /// </summary>
        public override long QuadruplesCount
            => GetQuadruplesCountAsync().GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronous count of the MySQL database quadruples (-1 in case of errors)
        /// </summary>
        public override Task<long> QuadruplesCountAsync
            => GetQuadruplesCountAsync();

        /// <summary>
        /// Connection string to the MySQL database
        /// </summary>
        /// <remarks>A new pooled connection is opened for each operation so that the store is safe to use concurrently.</remarks>
        private readonly string ConnectionString;

        /// <summary>
        /// Options customizing the behaviour of the store
        /// </summary>
        private readonly RDFMySQLStoreOptions Options;

        /// <summary>
        /// Flag indicating that the MySQL store instance has already been disposed
        /// </summary>
        private bool Disposed { get; set; }
        #endregion

        #region Ctors
        /// <summary>
        /// Default-ctor to build a MySQL store instance (with eventual options)
        /// </summary>
        public RDFMySQLStore(string mysqlConnectionString, RDFMySQLStoreOptions mysqlStoreOptions = null)
        {
            #region Guards
            //A blank connection string addresses no database so the store is refused before any I/O
            if (string.IsNullOrEmpty(mysqlConnectionString))
                throw new RDFStoreException("Cannot connect to MySQL store because: given \"mysqlConnectionString\" parameter is null or empty.");
            #endregion

            //Callers that give no options get the default timeouts
            Options = mysqlStoreOptions ?? new RDFMySQLStoreOptions();

            //Schema initialization and identity computation fail together as a store creation error
            try
            {
                //The manager creates the Quadruples table when it is missing
                RDFMySQLStoreManager mySqlStoreManager = new RDFMySQLStoreManager(mysqlConnectionString);

                //Initialization runs once here so that every later operation can assume the table exists
                mySqlStoreManager.EnsureQuadruplesTableExistsAsync().GetAwaiter().GetResult();

                //Identifies the provider of the store among the RDFSharp store types
                StoreType = "MYSQL";

                //Must be assigned before StoreID because ToString reads it to describe the database
                ConnectionString = mysqlConnectionString;

                //The same server and database always hash to the same identity
                StoreID = RDFModelUtilities.CreateHash(ToString());

                //Dispose reads the flag to release the store only once
                Disposed = false;
            }
            catch (Exception ex)
            {
                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot create MySQL store because: " + ex.Message, ex);
            }
        }

        /// <summary>
        /// Destroys the MySQL store instance
        /// </summary>
        ~RDFMySQLStore()
            => Dispose(false);
        #endregion

        #region Interfaces
        /// <summary>
        /// Gives the string representation of the MySQL store
        /// </summary>
        public override string ToString()
        {
            //Server and database are read from the connection string because no connection is kept open
            MySqlConnectionStringBuilder connectionStringBuilder = new MySqlConnectionStringBuilder(ConnectionString);

            //The server and the database tell two MySQL stores apart in the store identity
            return $"{base.ToString()}|SERVER={connectionStringBuilder.Server};DATABASE={connectionStringBuilder.Database}";
        }

        /// <summary>
        /// Disposes the MySQL store instance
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
        /// Asynchronously disposes the MySQL store (IAsyncDisposable)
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
        /// Releases the resources of the MySQL store instance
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
                MySqlConnection connection = new MySqlConnection(ConnectionString);

                //Stays null until the transaction is opened so that the catch knows whether a rollback is due
                MySqlTransaction transaction = null;

                try
                {
                    //Opening fails when the database is unreachable and the catch reports it
                    await connection.OpenAsync();

                    //Ignoring the quadruples that are already stored makes merging the same graph twice harmless
#if NET8_0_OR_GREATER
                    await
#endif
                    using (MySqlCommand insertCommand = new MySqlCommand(
                        "INSERT IGNORE INTO Quadruples(QuadrupleID, TripleFlavor, Context, ContextID, Subject, SubjectID, Predicate, PredicateID, Object, ObjectID) VALUES (@QID, @TFV, @CTX, @CTXID, @SUBJ, @SUBJID, @PRED, @PREDID, @OBJ, @OBJID)",
                        connection))
                    {
                        //A stalled insert is abandoned once the insert timeout of the store options expires
                        insertCommand.CommandTimeout = Options.InsertTimeout;

                        //Typed parameters keep RDF terms out of the SQL text so that quotes in them cannot break the statement
                        insertCommand.Parameters.Add(new MySqlParameter("QID", MySqlDbType.Int64));
                        insertCommand.Parameters.Add(new MySqlParameter("TFV", MySqlDbType.Int32));
                        insertCommand.Parameters.Add(new MySqlParameter("CTX", MySqlDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new MySqlParameter("CTXID", MySqlDbType.Int64));
                        insertCommand.Parameters.Add(new MySqlParameter("SUBJ", MySqlDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new MySqlParameter("SUBJID", MySqlDbType.Int64));
                        insertCommand.Parameters.Add(new MySqlParameter("PRED", MySqlDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new MySqlParameter("PREDID", MySqlDbType.Int64));
                        insertCommand.Parameters.Add(new MySqlParameter("OBJ", MySqlDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new MySqlParameter("OBJID", MySqlDbType.Int64));

                        //The statement is compiled once so that the per-triple executions skip parsing it again
                        await insertCommand.PrepareAsync();

                        //All the inserts of the graph commit together or not at all
                        transaction = await connection.BeginTransactionAsync();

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
                        await transaction.CommitAsync();
                    }
                }
                catch (Exception ex)
                {
                    //A failure midway must not leave a partial graph in the store so the inserts done so far are undone
                    if (transaction != null)
                        await transaction.RollbackAsync();

                    //Driver failures are surfaced as the store's own exception type
                    throw new RDFStoreException("Cannot insert data into MySQL store because: " + ex.Message, ex);
                }
                finally
                {
                    //The connection returns to the pool on the success and the failure path alike
                    await connection.CloseAsync();
#if NET8_0_OR_GREATER
                    await connection.DisposeAsync();
#else
                    //The driver changes the shape of its asynchronous release on newer runtimes: only this one works everywhere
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
                MySqlConnection connection = new MySqlConnection(ConnectionString);

                //Stays null until the transaction is opened so that the catch knows whether a rollback is due
                MySqlTransaction transaction = null;

                try
                {
                    //Opening fails when the database is unreachable and the catch reports it
                    await connection.OpenAsync();

                    //Ignoring a quadruple that is already stored makes adding it twice harmless
#if NET8_0_OR_GREATER
                    await
#endif
                    using (MySqlCommand insertCommand = new MySqlCommand(
                        "INSERT IGNORE INTO Quadruples(QuadrupleID, TripleFlavor, Context, ContextID, Subject, SubjectID, Predicate, PredicateID, Object, ObjectID) VALUES (@QID, @TFV, @CTX, @CTXID, @SUBJ, @SUBJID, @PRED, @PREDID, @OBJ, @OBJID)",
                        connection))
                    {
                        //A stalled insert is abandoned once the insert timeout of the store options expires
                        insertCommand.CommandTimeout = Options.InsertTimeout;

                        //Typed parameters keep RDF terms out of the SQL text so that quotes in them cannot break the statement
                        insertCommand.Parameters.Add(new MySqlParameter("QID", MySqlDbType.Int64));
                        insertCommand.Parameters.Add(new MySqlParameter("TFV", MySqlDbType.Int32));
                        insertCommand.Parameters.Add(new MySqlParameter("CTX", MySqlDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new MySqlParameter("CTXID", MySqlDbType.Int64));
                        insertCommand.Parameters.Add(new MySqlParameter("SUBJ", MySqlDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new MySqlParameter("SUBJID", MySqlDbType.Int64));
                        insertCommand.Parameters.Add(new MySqlParameter("PRED", MySqlDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new MySqlParameter("PREDID", MySqlDbType.Int64));
                        insertCommand.Parameters.Add(new MySqlParameter("OBJ", MySqlDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new MySqlParameter("OBJID", MySqlDbType.Int64));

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
                        await insertCommand.PrepareAsync();

                        //The insert is atomic so that a failure leaves the store untouched
                        transaction = await connection.BeginTransactionAsync();

                        //The command must join the transaction explicitly or its insert would commit on its own
                        insertCommand.Transaction = transaction;

                        //Stores the quadruple unless the same one is already there
                        await insertCommand.ExecuteNonQueryAsync();

                        //Other connections see the added quadruples only from this commit on
                        await transaction.CommitAsync();
                    }
                }
                catch (Exception ex)
                {
                    //A failed insert must leave the store untouched so the open transaction is undone
                    if (transaction != null)
                        await transaction.RollbackAsync();

                    //Driver failures are surfaced as the store's own exception type
                    throw new RDFStoreException("Cannot insert data into MySQL store because: " + ex.Message, ex);
                }
                finally
                {
                    //The connection returns to the pool on the success and the failure path alike
                    await connection.CloseAsync();
#if NET8_0_OR_GREATER
                    await connection.DisposeAsync();
#else
                    //The driver changes the shape of its asynchronous release on newer runtimes: only this one works everywhere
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
                MySqlConnection connection = new MySqlConnection(ConnectionString);

                //Stays null until the transaction is opened so that the catch knows whether a rollback is due
                MySqlTransaction transaction = null;

                try
                {
                    //Opening fails when the database is unreachable and the catch reports it
                    await connection.OpenAsync();

                    //The quadruple ID is the primary key so exactly the given quadruple is deleted
#if NET8_0_OR_GREATER
                    await
#endif
                    using (MySqlCommand deleteCommand = new MySqlCommand("DELETE FROM Quadruples WHERE QuadrupleID = @QID", connection))
                    {
                        //A stalled delete is abandoned once the delete timeout of the store options expires
                        deleteCommand.CommandTimeout = Options.DeleteTimeout;

                        //A typed parameter keeps the key out of the SQL text
                        deleteCommand.Parameters.Add(new MySqlParameter("QID", MySqlDbType.Int64));
                        deleteCommand.Parameters["QID"].Value = quadruple.QuadrupleID;

                        //The statement is compiled before any change is attempted so that a malformed one fails early
                        await deleteCommand.PrepareAsync();

                        //The delete is atomic so that a failure leaves the store untouched
                        transaction = await connection.BeginTransactionAsync();

                        //The command must join the transaction explicitly or its delete would commit on its own
                        deleteCommand.Transaction = transaction;

                        //Deletes the quadruple when it is stored and does nothing otherwise
                        await deleteCommand.ExecuteNonQueryAsync();

                        //Other connections stop seeing the removed quadruples only from this commit on
                        await transaction.CommitAsync();
                    }
                }
                catch (Exception ex)
                {
                    //A failed delete must leave the store untouched so the open transaction is undone
                    if (transaction != null)
                        await transaction.RollbackAsync();

                    //Driver failures are surfaced as the store's own exception type
                    throw new RDFStoreException("Cannot delete data from MySQL store because: " + ex.Message, ex);
                }
                finally
                {
                    //The connection returns to the pool on the success and the failure path alike
                    await connection.CloseAsync();
#if NET8_0_OR_GREATER
                    await connection.DisposeAsync();
#else
                    //The driver changes the shape of its asynchronous release on newer runtimes: only this one works everywhere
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
            MySqlConnection connection = new MySqlConnection(ConnectionString);

            //Stays null until the transaction is opened so that the catch knows whether a rollback is due
            MySqlTransaction transaction = null;

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //The command text is composed later from the accessors that are given
#if NET8_0_OR_GREATER
                await
#endif
                using (MySqlCommand deleteCommand = connection.CreateCommand())
                {
                    //A stalled delete is abandoned once the delete timeout of the store options expires
                    deleteCommand.CommandTimeout = Options.DeleteTimeout;

                    //The WHERE clause and its parameters follow the CSPOL accessors that are not null
                    PrepareSelectDeleteCommand(deleteCommand, "DELETE FROM Quadruples", c, s, p, o, l);

                    //The statement is compiled before any change is attempted so that a malformed one fails early
                    await deleteCommand.PrepareAsync();

                    //The delete is atomic so that a failure leaves the store untouched
                    transaction = await connection.BeginTransactionAsync();

                    //The command must join the transaction explicitly or its delete would commit on its own
                    deleteCommand.Transaction = transaction;

                    //No match is not an error: removing nothing leaves the store as requested
                    await deleteCommand.ExecuteNonQueryAsync();

                    //Other connections stop seeing the removed quadruples only from this commit on
                    await transaction.CommitAsync();
                }
            }
            catch (Exception ex)
            {
                //A failed delete must leave the store untouched so the open transaction is undone
                if (transaction != null)
                    await transaction.RollbackAsync();

                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot delete data from MySQL store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
                //The driver changes the shape of its asynchronous release on newer runtimes: only this one works everywhere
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
            MySqlConnection connection = new MySqlConnection(ConnectionString);

            //Stays null until the transaction is opened so that the catch knows whether a rollback is due
            MySqlTransaction transaction = null;

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //Without a WHERE clause the delete empties the whole Quadruples table
#if NET8_0_OR_GREATER
                await
#endif
                using (MySqlCommand deleteCommand = new MySqlCommand("DELETE FROM Quadruples", connection))
                {
                    //A stalled delete is abandoned once the delete timeout of the store options expires
                    deleteCommand.CommandTimeout = Options.DeleteTimeout;

                    //The statement is compiled before any change is attempted so that a malformed one fails early
                    await deleteCommand.PrepareAsync();

                    //The clear is atomic so that a failure never leaves the store half emptied
                    transaction = await connection.BeginTransactionAsync();

                    //The command must join the transaction explicitly or its delete would commit on its own
                    deleteCommand.Transaction = transaction;

                    //An already empty store is cleared without error
                    await deleteCommand.ExecuteNonQueryAsync();

                    //Other connections find the store empty only from this commit on
                    await transaction.CommitAsync();
                }
            }
            catch (Exception ex)
            {
                //A failed clear must leave the store untouched so the open transaction is undone
                if (transaction != null)
                    await transaction.RollbackAsync();

                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot delete data from MySQL store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
                //The driver changes the shape of its asynchronous release on newer runtimes: only this one works everywhere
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
            MySqlConnection connection = new MySqlConnection(ConnectionString);

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //The EXISTS probe stops at the first match on the primary key instead of counting rows
#if NET8_0_OR_GREATER
                await
#endif
                using (MySqlCommand selectCommand = new MySqlCommand("SELECT COUNT(1) WHERE EXISTS(SELECT 1 FROM Quadruples WHERE QuadrupleID = @QID)", connection))
                {
                    //A stalled read is abandoned once the select timeout of the store options expires
                    selectCommand.CommandTimeout = Options.SelectTimeout;

                    //A typed parameter keeps the key out of the SQL text
                    selectCommand.Parameters.Add(new MySqlParameter("QID", MySqlDbType.Int64));
                    selectCommand.Parameters["QID"].Value = quadruple.QuadrupleID;

                    //The statement is compiled before it runs so that a malformed one fails early
                    await selectCommand.PrepareAsync();

                    //The probe yields 1 when a row carries the quadruple ID and 0 otherwise
                    int existsFlag = int.Parse((await selectCommand.ExecuteScalarAsync()).ToString());

                    return existsFlag == 1;
                }
            }
            catch (Exception ex)
            {
                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot read data from MySQL store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
                //The driver changes the shape of its asynchronous release on newer runtimes: only this one works everywhere
                connection.Dispose();
#endif
            }
        }

        /// <summary>
        /// Selects the quadruples which satisfy the given combination of CSPOL accessors (null values are handled as wildcards)
        /// </summary>
        /// <exception cref="RDFStoreException">Thrown when both Object and Literal are given</exception>
        public override List<RDFQuadruple> SelectQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => SelectQuadruplesAsync(c,s,p,o,l).GetAwaiter().GetResult();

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
            MySqlConnection connection = new MySqlConnection(ConnectionString);

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //The command text is composed later from the accessors that are given
#if NET8_0_OR_GREATER
                await
#endif
                using (MySqlCommand selectCommand = connection.CreateCommand())
                {
                    //A stalled read is abandoned once the select timeout of the store options expires
                    selectCommand.CommandTimeout = Options.SelectTimeout;

                    //The columns are listed in the order that ParseQuadruple reads them (flavor, context, subject, predicate, object)
                    PrepareSelectDeleteCommand(selectCommand, "SELECT TripleFlavor, Context, Subject, Predicate, Object FROM Quadruples", c, s, p, o, l);

                    //The reader is released as soon as the rows are consumed so that the connection can close
#if NET8_0_OR_GREATER
                    await
#endif
                    using (MySqlDataReader quadrupleReader = await selectCommand.ExecuteReaderAsync(CommandBehavior.Default))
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
                throw new RDFStoreException("Cannot read data from MySQL store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
                //The driver changes the shape of its asynchronous release on newer runtimes: only this one works everywhere
                connection.Dispose();
#endif
            }

            return selectedQuadruples;
        }

        /// <summary>
        /// Asynchronously counts the MySQL database quadruples
        /// </summary>
        private async Task<long> GetQuadruplesCountAsync()
        {
            //Every call works on its own connection so that concurrent callers never share one
            MySqlConnection connection = new MySqlConnection(ConnectionString);

            try
            {
                //Opening fails when the database is unreachable and the catch reports it as -1
                await connection.OpenAsync();

                //Counting every row of the Quadruples table gives the size of the store
#if NET8_0_OR_GREATER
                await
#endif
                using (MySqlCommand selectCommand = new MySqlCommand("SELECT COUNT(*) FROM Quadruples", connection))
                {
                    //A stalled read is abandoned once the select timeout of the store options expires
                    selectCommand.CommandTimeout = Options.SelectTimeout;

                    //The driver returns the count as an object that is parsed back to a number
                    long quadruplesCount = long.Parse((await selectCommand.ExecuteScalarAsync(CancellationToken.None)).ToString());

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
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
                //The driver changes the shape of its asynchronous release on newer runtimes: only this one works everywhere
                connection.Dispose();
#endif
            }
        }
        #endregion

        #region Optimize
        /// <summary>
        /// Asynchronously optimizes "Quadruples" table of MySQL store
        /// </summary>
        public async Task OptimizeAsync()
        {
            //Every call works on its own connection so that concurrent callers never share one
            MySqlConnection connection = new MySqlConnection(ConnectionString);

            try
            {
                //Opening fails when the database is unreachable and the catch reports it
                await connection.OpenAsync();

                //OPTIMIZE TABLE defragments the Quadruples table and refreshes the statistics of its indexes
#if NET8_0_OR_GREATER
                await
#endif
                using (MySqlCommand optimizeCommand = new MySqlCommand("OPTIMIZE TABLE Quadruples", connection))
                {
                    //The table is rebuilt in place while the store stays usable
                    await optimizeCommand.ExecuteNonQueryAsync();
                }
            }
            catch (Exception ex)
            {
                //Driver failures are surfaced as the store's own exception type
                throw new RDFStoreException("Cannot optimize MySQL store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection returns to the pool on the success and the failure path alike
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
                //The driver changes the shape of its asynchronous release on newer runtimes: only this one works everywhere
                connection.Dispose();
#endif
            }
        }
        #endregion

        #region Utilities
        /// <summary>
        /// Composes the WHERE clause and the parameters of the command from the given CSPOL accessors
        /// </summary>
        private static void PrepareSelectDeleteCommand(MySqlCommand command, string baseSql, RDFContext c, RDFResource s, RDFResource p, RDFResource o, RDFLiteral l)
        {
            //Collects one condition per accessor that is given so that they can be combined with AND
            List<string> conditions = new List<string>();

            if (c != null)
            {
                //The ContextID hash is compared so that the index on it serves the lookup
                conditions.Add("ContextID = @CTXID");
                command.Parameters.Add(new MySqlParameter("CTXID", MySqlDbType.Int64));
                command.Parameters["CTXID"].Value = c.PatternMemberID;
            }

            if (s != null)
            {
                //The SubjectID hash is compared so that the index on it serves the lookup
                conditions.Add("SubjectID = @SUBJID");
                command.Parameters.Add(new MySqlParameter("SUBJID", MySqlDbType.Int64));
                command.Parameters["SUBJID"].Value = s.PatternMemberID;
            }

            if (p != null)
            {
                //The PredicateID hash is compared so that the index on it serves the lookup
                conditions.Add("PredicateID = @PREDID");
                command.Parameters.Add(new MySqlParameter("PREDID", MySqlDbType.Int64));
                command.Parameters["PREDID"].Value = p.PatternMemberID;
            }

            if (o != null)
            {
                //The ObjectID hash is compared so that the index on it serves the lookup
                conditions.Add("ObjectID = @OBJID");
                command.Parameters.Add(new MySqlParameter("OBJID", MySqlDbType.Int64));
                command.Parameters["OBJID"].Value = o.PatternMemberID;

                //Only SPO quadruples carry a resource as object so literal-valued ones are excluded
                conditions.Add("TripleFlavor = @TFV");
                command.Parameters.Add(new MySqlParameter("TFV", MySqlDbType.Int32));
                command.Parameters["TFV"].Value = (int)RDFModelEnums.RDFTripleFlavors.SPO;
            }

            if (l != null)
            {
                //The ObjectID hash is compared so that the index on it serves the lookup
                conditions.Add("ObjectID = @OBJID");
                command.Parameters.Add(new MySqlParameter("OBJID", MySqlDbType.Int64));
                command.Parameters["OBJID"].Value = l.PatternMemberID;

                //Only SPL quadruples carry a literal as object so resource-valued ones are excluded
                conditions.Add("TripleFlavor = @TFV");
                command.Parameters.Add(new MySqlParameter("TFV", MySqlDbType.Int32));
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