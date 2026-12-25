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

using FirebirdSql.Data.FirebirdClient;
using RDFSharp.Model;
using RDFSharp.Store;
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.Firebird
{
    /// <summary>
    /// RDFFirebirdStore represents a store backed on Firebird engine
    /// </summary>
    #if NET8_0_OR_GREATER
    public sealed class RDFFirebirdStore : RDFStore, IDisposable, IAsyncDisposable
    #else
    public sealed class RDFFirebirdStore : RDFStore, IDisposable
    #endif
    {
        #region Properties
        /// <summary>
        /// Count of the Firebird service quadruples (-1 in case of errors)
        /// </summary>
        public override long QuadruplesCount
            => GetQuadruplesCountAsync().GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronous count of the Firebird service quadruples (-1 in case of errors)
        /// </summary>
        public override Task<long> QuadruplesCountAsync
            => GetQuadruplesCountAsync();

        /// <summary>
        /// Connection string from which every operation opens its own pooled connection
        /// </summary>
        private readonly string ConnectionString;

        /// <summary>
        /// Options customizing the behaviour of the store
        /// </summary>
        private readonly RDFFirebirdStoreOptions Options;

        /// <summary>
        /// Flag indicating that the Firebird store instance has already been disposed
        /// </summary>
        private bool Disposed { get; set; }
        #endregion

        #region Ctors
        /// <summary>
        /// Default-ctor to build a Firebird store instance
        /// </summary>
        public RDFFirebirdStore(string firebirdConnectionString, RDFFirebirdStoreOptions firebirdStoreOptions=null)
        {
            #region Guards
            //Without a connection string no operation of the store could ever reach the database
            if (string.IsNullOrEmpty(firebirdConnectionString))
                throw new RDFStoreException("Cannot connect to Firebird store because: given \"firebirdConnectionString\" parameter is null or empty.");
            #endregion

            //Callers that do not care about timeouts get the defaults of the options class
            Options = firebirdStoreOptions ?? new RDFFirebirdStoreOptions();

            try
            {
                //The manager creates the database file and the Quadruples table when they do not exist yet
                RDFFirebirdStoreManager firebirdStoreManager = new RDFFirebirdStoreManager(firebirdConnectionString);
                firebirdStoreManager.InitializeDatabaseAndTableAsync().GetAwaiter().GetResult();

                //The identity of the store is assigned only after the schema is guaranteed to exist
                StoreType = "FIREBIRD";
                ConnectionString = firebirdConnectionString;
                StoreID = RDFModelUtilities.CreateHash(ToString());

                //Dispose reads the flag to release the store only once
                Disposed = false;
            }
            catch (Exception ex)
            {
                //Schema initialization failures reach the caller as the store's own exception type
                throw new RDFStoreException("Cannot create Firebird store because: " + ex.Message, ex);
            }
        }

        /// <summary>
        /// Destroys the Firebird store instance
        /// </summary>
        ~RDFFirebirdStore()
            => Dispose(false);
        #endregion

        #region Interfaces
        /// <summary>
        /// Gives the string representation of the Firebird store
        /// </summary>
        public override string ToString()
        {
            //The builder reads server and database from the connection string without opening any connection
            FbConnectionStringBuilder connectionStringBuilder = new FbConnectionStringBuilder(ConnectionString);

            //Server and database tell apart two stores that share the same store type
            return $"{base.ToString()}|SERVER={connectionStringBuilder.DataSource};DATABASE={connectionStringBuilder.Database}";
        }

        /// <summary>
        /// Disposes the Firebird store instance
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
        /// Asynchronously disposes the Firebird store (IAsyncDisposable)
        /// </summary>
        ValueTask IAsyncDisposable.DisposeAsync()
        {
            //Disposal needs no awaiting because connections are closed by each operation
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);

            //Hands back an already completed task as the disposal finished synchronously
            return ValueTask.CompletedTask;
        }
#endif

        /// <summary>
        /// Disposes the Firebird store instance  (business logic of resources disposal)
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
            //A null graph has nothing to merge so the store is returned untouched
            if (graph != null)
            {
                //Every triple of the graph is stored under the context of the graph itself
                RDFContext graphContext = new RDFContext(graph.Context);

                //A dedicated connection per call lets concurrent callers share the store safely
                FbConnection connection = new FbConnection(ConnectionString);

                //Stays null until the transaction begins so that the catch knows whether a rollback is due
                FbTransaction transaction = null;
                try
                {
                    //The connection is opened inside the try so that an unreachable server surfaces as a store exception
                    await connection.OpenAsync();

                    //The upsert matched on the quadruple hash makes merging the same graph twice a no-op instead of a duplicate
#if NET8_0_OR_GREATER
                    await
#endif
                    using (FbCommand insertCommand = new FbCommand(
                        "UPDATE OR INSERT INTO Quadruples (QuadrupleID, TripleFlavor, Context, ContextID, Subject, SubjectID, Predicate, PredicateID, Object, ObjectID) VALUES (@QID, @TFV, @CTX, @CTXID, @SUBJ, @SUBJID, @PRED, @PREDID, @OBJ, @OBJID) MATCHING (QuadrupleID)",
                        connection))
                    {
                        //A stalled insert is abandoned once the insert timeout of the store options expires
                        insertCommand.CommandTimeout = Options.InsertTimeout;

                        //Typed parameters let the prepared statement be reused for every triple of the graph
                        insertCommand.Parameters.Add(new FbParameter("QID", FbDbType.BigInt));
                        insertCommand.Parameters.Add(new FbParameter("TFV", FbDbType.Integer));
                        insertCommand.Parameters.Add(new FbParameter("CTX", FbDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new FbParameter("CTXID", FbDbType.BigInt));
                        insertCommand.Parameters.Add(new FbParameter("SUBJ", FbDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new FbParameter("SUBJID", FbDbType.BigInt));
                        insertCommand.Parameters.Add(new FbParameter("PRED", FbDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new FbParameter("PREDID", FbDbType.BigInt));
                        insertCommand.Parameters.Add(new FbParameter("OBJ", FbDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new FbParameter("OBJID", FbDbType.BigInt));

                        //Preparing once lets Firebird compile the upsert a single time for the whole graph
                        await insertCommand.PrepareAsync();

                        //All the inserts of the graph commit together or not at all
                        transaction = await connection.BeginTransactionAsync();

                        //The command must run inside the transaction or Firebird rejects it
                        insertCommand.Transaction = transaction;

                        foreach (RDFTriple triple in graph)
                        {
                            //The hash identifies the quadruple while the ID columns support indexed lookups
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

                            //The upsert overwrites the quadruple when it is already stored
                            await insertCommand.ExecuteNonQueryAsync();
                        }

                        //The graph becomes visible to other readers only when every triple went through
                        await transaction.CommitAsync();
                    }
                }
                catch (Exception ex)
                {
                    //No transaction exists when the failure happened before it began
                    //A failing triple must not leave a partially merged graph behind
                    if (transaction != null)
                        await transaction.RollbackAsync();

                    //Callers of the store only have to deal with its own exception type
                    throw new RDFStoreException("Cannot insert data into Firebird store because: " + ex.Message, ex);
                }
                finally
                {
                    //The connection goes back to the pool on both the success and the failure path
                    await connection.CloseAsync();
#if NET8_0_OR_GREATER
                    await connection.DisposeAsync();
#else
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
            //A null quadruple has nothing to add so the store is returned untouched
            if (quadruple != null)
            {
                //A dedicated connection per call lets concurrent callers share the store safely
                FbConnection connection = new FbConnection(ConnectionString);

                //Stays null until the transaction begins so that the catch knows whether a rollback is due
                FbTransaction transaction = null;
                try
                {
                    //The connection is opened inside the try so that an unreachable server surfaces as a store exception
                    await connection.OpenAsync();

                    //The upsert matched on the quadruple hash makes adding the same quadruple twice a no-op instead of a duplicate
#if NET8_0_OR_GREATER
                    await
#endif
                    using (FbCommand insertCommand = new FbCommand(
                        "UPDATE OR INSERT INTO Quadruples (QuadrupleID, TripleFlavor, Context, ContextID, Subject, SubjectID, Predicate, PredicateID, Object, ObjectID) VALUES (@QID, @TFV, @CTX, @CTXID, @SUBJ, @SUBJID, @PRED, @PREDID, @OBJ, @OBJID) MATCHING (QuadrupleID)",
                        connection))
                    {
                        //A stalled insert is abandoned once the insert timeout of the store options expires
                        insertCommand.CommandTimeout = Options.InsertTimeout;

                        //Typed parameters keep RDF terms out of the SQL text since they may contain quotes
                        insertCommand.Parameters.Add(new FbParameter("QID", FbDbType.BigInt));
                        insertCommand.Parameters.Add(new FbParameter("TFV", FbDbType.Integer));
                        insertCommand.Parameters.Add(new FbParameter("CTX", FbDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new FbParameter("CTXID", FbDbType.BigInt));
                        insertCommand.Parameters.Add(new FbParameter("SUBJ", FbDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new FbParameter("SUBJID", FbDbType.BigInt));
                        insertCommand.Parameters.Add(new FbParameter("PRED", FbDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new FbParameter("PREDID", FbDbType.BigInt));
                        insertCommand.Parameters.Add(new FbParameter("OBJ", FbDbType.VarChar, 1000));
                        insertCommand.Parameters.Add(new FbParameter("OBJID", FbDbType.BigInt));

                        //The hash identifies the quadruple while the ID columns support indexed lookups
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

                        //Preparing lets Firebird validate the typed parameters before the data is written
                        await insertCommand.PrepareAsync();

                        //The insert runs as a single unit of work
                        transaction = await connection.BeginTransactionAsync();

                        //The command must run inside the transaction or Firebird rejects it
                        insertCommand.Transaction = transaction;

                        //The upsert overwrites the quadruple when it is already stored
                        await insertCommand.ExecuteNonQueryAsync();

                        //The quadruple becomes visible to other readers only once the insert succeeded
                        await transaction.CommitAsync();
                    }
                }
                catch (Exception ex)
                {
                    //No transaction exists when the failure happened before it began
                    //A failing insert must not leave locks held on the table
                    if (transaction != null)
                        await transaction.RollbackAsync();

                    //Callers of the store only have to deal with its own exception type
                    throw new RDFStoreException("Cannot insert data into Firebird store because: " + ex.Message, ex);
                }
                finally
                {
                    //The connection goes back to the pool on both the success and the failure path
                    await connection.CloseAsync();
#if NET8_0_OR_GREATER
                    await connection.DisposeAsync();
#else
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
            //A null quadruple has nothing to remove so the store is returned untouched
            if (quadruple != null)
            {
                //A dedicated connection per call lets concurrent callers share the store safely
                FbConnection connection = new FbConnection(ConnectionString);

                //Stays null until the transaction begins so that the catch knows whether a rollback is due
                FbTransaction transaction = null;
                try
                {
                    //The connection is opened inside the try so that an unreachable server surfaces as a store exception
                    await connection.OpenAsync();

                    //The quadruple is addressed by its unique hash which is the primary key of the table
#if NET8_0_OR_GREATER
                    await
#endif
                    using (FbCommand deleteCommand = new FbCommand("DELETE FROM Quadruples WHERE QuadrupleID = @QID", connection))
                    {
                        //A stalled delete is abandoned once the delete timeout of the store options expires
                        deleteCommand.CommandTimeout = Options.DeleteTimeout;

                        //A typed parameter keeps the hash out of the SQL text
                        deleteCommand.Parameters.Add(new FbParameter("QID", FbDbType.BigInt));
                        deleteCommand.Parameters["QID"].Value = quadruple.QuadrupleID;

                        //Preparing lets Firebird validate the typed parameter before the data is touched
                        await deleteCommand.PrepareAsync();

                        //The delete runs as a single unit of work
                        transaction = await connection.BeginTransactionAsync();

                        //The command must run inside the transaction or Firebird rejects it
                        deleteCommand.Transaction = transaction;

                        //Removing a quadruple that is not stored is not an error
                        await deleteCommand.ExecuteNonQueryAsync();

                        //The removal becomes visible to other readers only once the delete succeeded
                        await transaction.CommitAsync();
                    }
                }
                catch (Exception ex)
                {
                    //No transaction exists when the failure happened before it began
                    //A failing delete must not leave locks held on the table
                    if (transaction != null)
                        await transaction.RollbackAsync();

                    //Callers of the store only have to deal with its own exception type
                    throw new RDFStoreException("Cannot delete data from Firebird store because: " + ex.Message, ex);
                }
                finally
                {
                    //The connection goes back to the pool on both the success and the failure path
                    await connection.CloseAsync();
#if NET8_0_OR_GREATER
                    await connection.DisposeAsync();
#else
                    connection.Dispose();
#endif
                }
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }

        /// <summary>
        /// Removes the quadruples which satisfy the given CSPOL accessors (null values act as wildcards and Object and Literal are mutually exclusive)
        /// </summary>
        public override RDFStore RemoveQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => RemoveQuadruplesAsync(c, s, p, o, l).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously removes the quadruples which satisfy the given CSPOL accessors (null values act as wildcards and Object and Literal are mutually exclusive)
        /// </summary>
        public override async Task<RDFStore> RemoveQuadruplesAsync(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
        {
            #region Guards
            //An object and a literal would both claim the object position of the quadruple
            if (o != null && l != null)
                throw new RDFStoreException("Cannot access a store when both object and literals are given: they must be mutually exclusive!");
            #endregion

            //A dedicated connection per call lets concurrent callers share the store safely
            FbConnection connection = new FbConnection(ConnectionString);

            //Stays null until the transaction begins so that the catch knows whether a rollback is due
            FbTransaction transaction = null;
            try
            {
                //The connection is opened inside the try so that an unreachable server surfaces as a store exception
                await connection.OpenAsync();

                //The command text and parameters depend on which CSPOL accessors are given
#if NET8_0_OR_GREATER
                await
#endif
                using (FbCommand deleteCommand = connection.CreateCommand())
                {
                    //A stalled delete is abandoned once the delete timeout of the store options expires
                    deleteCommand.CommandTimeout = Options.DeleteTimeout;

                    //Composes the WHERE clause so that only the quadruples matching the given accessors are removed
                    PrepareSelectDeleteCommand(deleteCommand, "DELETE FROM Quadruples", c, s, p, o, l);

                    //Preparing lets Firebird validate the typed parameters before the data is touched
                    await deleteCommand.PrepareAsync();

                    //The delete runs as a single unit of work
                    transaction = await connection.BeginTransactionAsync();

                    //The command must run inside the transaction or Firebird rejects it
                    deleteCommand.Transaction = transaction;

                    //Removing nothing when no quadruple matches is not an error
                    await deleteCommand.ExecuteNonQueryAsync();

                    //The removal becomes visible to other readers only once the delete succeeded
                    await transaction.CommitAsync();
                }
            }
            catch (Exception ex)
            {
                //No transaction exists when the failure happened before it began
                //A failing delete must not leave locks held on the table
                if (transaction != null)
                    await transaction.RollbackAsync();

                //Callers of the store only have to deal with its own exception type
                throw new RDFStoreException("Cannot delete data from Firebird store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection goes back to the pool on both the success and the failure path
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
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
            //A dedicated connection per call lets concurrent callers share the store safely
            FbConnection connection = new FbConnection(ConnectionString);

            //Stays null until the transaction begins so that the catch knows whether a rollback is due
            FbTransaction transaction = null;
            try
            {
                //The connection is opened inside the try so that an unreachable server surfaces as a store exception
                await connection.OpenAsync();

                //The delete has no WHERE clause because every quadruple of every context must go
#if NET8_0_OR_GREATER
                await
#endif
                using (FbCommand deleteCommand = new FbCommand("DELETE FROM Quadruples", connection))
                {
                    //A stalled delete is abandoned once the delete timeout of the store options expires
                    deleteCommand.CommandTimeout = Options.DeleteTimeout;

                    //Preparing lets Firebird validate the statement before the data is touched
                    await deleteCommand.PrepareAsync();

                    //The store is emptied entirely or left as it was
                    transaction = await connection.BeginTransactionAsync();

                    //The command must run inside the transaction or Firebird rejects it
                    deleteCommand.Transaction = transaction;

                    //Clearing an already empty store is not an error
                    await deleteCommand.ExecuteNonQueryAsync();

                    //The emptied store becomes visible to other readers only once the delete succeeded
                    await transaction.CommitAsync();
                }
            }
            catch (Exception ex)
            {
                //No transaction exists when the failure happened before it began
                //A failing delete must not leave locks held on the table
                if (transaction != null)
                    await transaction.RollbackAsync();

                //Callers of the store only have to deal with its own exception type
                throw new RDFStoreException("Cannot delete data from Firebird store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection goes back to the pool on both the success and the failure path
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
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
            //A null quadruple can never be stored so no round trip to the database is needed
            if (quadruple == null)
                return false;

            //A dedicated connection per call lets concurrent callers share the store safely
            FbConnection connection = new FbConnection(ConnectionString);
            try
            {
                //The connection is opened inside the try so that an unreachable server surfaces as a store exception
                await connection.OpenAsync();

                //EXISTS lets Firebird stop at the first match while RDB$DATABASE supplies the single row that carries the answer
#if NET8_0_OR_GREATER
                await
#endif
                using (FbCommand selectCommand = new FbCommand("SELECT COUNT(1) FROM RDB$DATABASE WHERE EXISTS(SELECT 1 FROM Quadruples WHERE QuadrupleID = @QID)", connection))
                {
                    //A stalled read is abandoned once the select timeout of the store options expires
                    selectCommand.CommandTimeout = Options.SelectTimeout;

                    //A typed parameter keeps the hash out of the SQL text
                    selectCommand.Parameters.Add(new FbParameter("QID", FbDbType.BigInt));
                    selectCommand.Parameters["QID"].Value = quadruple.QuadrupleID;

                    //Preparing lets Firebird validate the typed parameter before the lookup
                    await selectCommand.PrepareAsync();

                    //The scalar is 1 when the quadruple exists and 0 otherwise
                    int matchingQuadruplesCount = int.Parse((await selectCommand.ExecuteScalarAsync()).ToString());

                    return matchingQuadruplesCount == 1;
                }
            }
            catch (Exception ex)
            {
                //Callers of the store only have to deal with its own exception type
                throw new RDFStoreException("Cannot read data from Firebird store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection goes back to the pool on both the success and the failure path
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
                connection.Dispose();
#endif
            }
        }

        /// <summary>
        /// Selects the quadruples which satisfy the given CSPOL accessors (null values act as wildcards and Object and Literal are mutually exclusive)
        /// </summary>
        /// <exception cref="RDFStoreException"></exception>
        public override List<RDFQuadruple> SelectQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => SelectQuadruplesAsync(c,s,p,o,l).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously selects the quadruples which satisfy the given CSPOL accessors (null values act as wildcards and Object and Literal are mutually exclusive)
        /// </summary>
        /// <exception cref="RDFStoreException"></exception>
        public override async Task<List<RDFQuadruple>> SelectQuadruplesAsync(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
        {
            #region Guards
            //An object and a literal would both claim the object position of the quadruple
            if (o != null && l != null)
                throw new RDFStoreException("Cannot access a store when both object and literals are given: they must be mutually exclusive!");
            #endregion

            //Collects the quadruples read from the database so that the reader can be closed before returning
            List<RDFQuadruple> selectedQuadruples = new List<RDFQuadruple>();

            //A dedicated connection per call lets concurrent callers share the store safely
            FbConnection connection = new FbConnection(ConnectionString);
            try
            {
                //The connection is opened inside the try so that an unreachable server surfaces as a store exception
                await connection.OpenAsync();

                //The command text and parameters depend on which CSPOL accessors are given
#if NET8_0_OR_GREATER
                await
#endif
                using (FbCommand selectCommand = connection.CreateCommand())
                {
                    //A stalled read is abandoned once the select timeout of the store options expires
                    selectCommand.CommandTimeout = Options.SelectTimeout;

                    //Composes the WHERE clause so that only the quadruples matching the given accessors are read
                    PrepareSelectDeleteCommand(selectCommand, "SELECT TripleFlavor, Context, Subject, Predicate, Object FROM Quadruples", c, s, p, o, l);

                    //The reader streams the matching rows without loading them all in memory first
#if NET8_0_OR_GREATER
                    await
#endif
                    using (FbDataReader quadruplesReader = await selectCommand.ExecuteReaderAsync())
                    {
                        //Every row is turned back into the RDF quadruple it was stored from
                        while (await quadruplesReader.ReadAsync())
                            selectedQuadruples.Add(RDFStoreUtilities.ParseQuadruple(quadruplesReader));
                    }
                }
            }
            catch (Exception ex)
            {
                //Callers of the store only have to deal with its own exception type
                throw new RDFStoreException("Cannot read data from Firebird store because: " + ex.Message, ex);
            }
            finally
            {
                //The connection goes back to the pool on both the success and the failure path
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
                connection.Dispose();
#endif
            }

            return selectedQuadruples;
        }

        /// <summary>
        /// Asynchronously counts the Firebird database quadruples
        /// </summary>
        private async Task<long> GetQuadruplesCountAsync()
        {
            //A dedicated connection per call lets concurrent callers share the store safely
            FbConnection connection = new FbConnection(ConnectionString);
            try
            {
                //The connection is opened inside the try so that an unreachable server is reported as -1
                await connection.OpenAsync();

                //The count spans every context since the store is a single table of quadruples
#if NET8_0_OR_GREATER
                await
#endif
                using (FbCommand selectCommand = new FbCommand("SELECT COUNT(*) FROM Quadruples", connection))
                {
                    //A stalled read is abandoned once the select timeout of the store options expires
                    selectCommand.CommandTimeout = Options.SelectTimeout;

                    //The scalar is the number of rows of the Quadruples table
                    long quadruplesCount = long.Parse((await selectCommand.ExecuteScalarAsync(CancellationToken.None)).ToString());

                    return quadruplesCount;
                }
            }
            catch
            {
                return -1;
            }
            finally
            {
                //The connection goes back to the pool on both the success and the failure path
                await connection.CloseAsync();
#if NET8_0_OR_GREATER
                await connection.DisposeAsync();
#else
                connection.Dispose();
#endif
            }
        }
        #endregion

        #region Utilities
        /// <summary>
        /// Composes the WHERE clause and the parameters of a select or delete command from the given CSPOL accessors
        /// </summary>
        private static void PrepareSelectDeleteCommand(FbCommand command, string baseSql, RDFContext c, RDFResource s, RDFResource p, RDFResource o, RDFLiteral l)
        {
            //Collects one condition per given accessor so that unset accessors act as wildcards
            List<string> conditions = new List<string>();

            if (c != null)
            {
                //The hashed ID column is matched because it is indexed
                conditions.Add("ContextID = @CTXID");
                command.Parameters.Add(new FbParameter("CTXID", FbDbType.BigInt));
                command.Parameters["CTXID"].Value = c.PatternMemberID;
            }

            if (s != null)
            {
                //The hashed ID column is matched because it is indexed
                conditions.Add("SubjectID = @SUBJID");
                command.Parameters.Add(new FbParameter("SUBJID", FbDbType.BigInt));
                command.Parameters["SUBJID"].Value = s.PatternMemberID;
            }

            if (p != null)
            {
                //The hashed ID column is matched because it is indexed
                conditions.Add("PredicateID = @PREDID");
                command.Parameters.Add(new FbParameter("PREDID", FbDbType.BigInt));
                command.Parameters["PREDID"].Value = p.PatternMemberID;
            }

            if (o != null)
            {
                //The hashed ID column is matched because it is indexed
                conditions.Add("ObjectID = @OBJID");
                command.Parameters.Add(new FbParameter("OBJID", FbDbType.BigInt));
                command.Parameters["OBJID"].Value = o.PatternMemberID;

                //The SPO flavor prevents a literal with the same hash from being matched
                conditions.Add("TripleFlavor = @TFV");
                command.Parameters.Add(new FbParameter("TFV", FbDbType.Integer));
                command.Parameters["TFV"].Value = RDFModelEnums.RDFTripleFlavors.SPO;
            }

            if (l != null)
            {
                //The hashed ID column is matched because it is indexed
                conditions.Add("ObjectID = @OBJID");
                command.Parameters.Add(new FbParameter("OBJID", FbDbType.BigInt));
                command.Parameters["OBJID"].Value = l.PatternMemberID;

                //The SPL flavor prevents a resource with the same hash from being matched
                conditions.Add("TripleFlavor = @TFV");
                command.Parameters.Add(new FbParameter("TFV", FbDbType.Integer));
                command.Parameters["TFV"].Value = RDFModelEnums.RDFTripleFlavors.SPL;
            }

            //Without any accessor the command applies to every quadruple of the store
            command.CommandText = conditions.Count > 0
                ? $"{baseSql} WHERE {string.Join(" AND ", conditions)}"
                : baseSql;
        }
        #endregion

        #endregion
    }
}