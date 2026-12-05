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

using Azure;
using Azure.Data.Tables;
using RDFSharp.Model;
using RDFSharp.Store;
using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.Linq;
using System.Linq.Expressions;
using System.Net;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.AzureTable
{
    /// <summary>
    /// RDFAzureTableStore represents a RDFStore backed on Azure Table service
    /// </summary>
    #if NET8_0_OR_GREATER
    public sealed class RDFAzureTableStore : RDFStore, IDisposable, IAsyncDisposable
    #else
    public sealed class RDFAzureTableStore : RDFStore, IDisposable
    #endif
    {
        #region Properties
        /// <summary>
        /// Count of the Azure Table service quadruples (-1 in case of errors)
        /// </summary>
        public override long QuadruplesCount
            => GetQuadruplesCountAsync().GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronous count of the Azure Table service quadruples (-1 in case of errors)
        /// </summary>
        public override Task<long> QuadruplesCountAsync
            => GetQuadruplesCountAsync();

        /// <summary>
        /// Client of the Azure Table service hosting the quadruples table
        /// </summary>
        private TableServiceClient ServiceClient { get; set; }

        /// <summary>
        /// Client of the table storing the quadruples of the store
        /// </summary>
        private TableClient Client { get; set; }

        /// <summary>
        /// Flag indicating that the Azure Table store instance has already been disposed
        /// </summary>
        private bool Disposed { get; set; }

        /// <summary>
        /// Columns fetched by the count, so that quadruples are counted without downloading their terms
        /// </summary>
        private static readonly string[] SelectColumns = { "RowKey" };
        #endregion

        #region Ctors
        /// <summary>
        /// Default-ctor to build a local (emulator/azurite) Azure Table store instance
        /// </summary>
        public RDFAzureTableStore() : this("DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;QueueEndpoint=http://127.0.0.1:10001/devstoreaccount1;TableEndpoint=http://127.0.0.1:10002/devstoreaccount1;") { }

        /// <summary>
        /// Default-ctor to build an Azure Table store instance
        /// </summary>
        public RDFAzureTableStore(string azureStorageConnectionString)
        {
            #region Guards
            //Without a connection string the client has no storage account to talk to
            if (string.IsNullOrEmpty(azureStorageConnectionString))
                throw new RDFStoreException("Cannot connect to Azure Table store because: given \"azureStorageConnectionString\" parameter is null or empty.");
            #endregion

            //Provider tag lets the core tell this store apart from any other one
            StoreType = "AZURE-TABLE";

            //The clients are thread-safe and cheap: one pair serves every operation of the store
            ServiceClient = new TableServiceClient(azureStorageConnectionString);

            //All the quadruples of the store live in this single table
            Client = ServiceClient.GetTableClient("Quadruples");

            //Account and table names are part of the identity hash, so the clients must exist before it is computed
            StoreID = RDFModelUtilities.CreateHash(ToString());

            //Dispose reads the flag to release the clients only once
            Disposed = false;

            //The table must exist before the first operation: an unreachable or unauthorized account fails here
            try
            {
                //Creation is idempotent, so a table filled by earlier sessions is left untouched
                Client.CreateIfNotExists();
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot create Azure Table store because: " + ex.Message, ex);
            }
        }

        /// <summary>
        /// Destroys the Azure Table store instance
        /// </summary>
        ~RDFAzureTableStore()
            => Dispose(false);
        #endregion

        #region Interfaces
        /// <summary>
        /// Gives the string representation of the Azure Table store
        /// </summary>
        public override string ToString()
            => $"{base.ToString()}|ACCOUNT-NAME={Client.AccountName};TABLE-NAME={Client.Name}";

        /// <summary>
        /// Disposes the Azure Table store instance (IDisposable)
        /// </summary>
        public void Dispose()
        {
            //An explicit disposal releases the references to the clients
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);
        }

#if NET8_0_OR_GREATER
        /// <summary>
        /// Asynchronously disposes the Azure Table store (IAsyncDisposable)
        /// </summary>
        ValueTask IAsyncDisposable.DisposeAsync()
        {
            //The release is synchronous: the async contract is served by the same release as Dispose
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);
            return ValueTask.CompletedTask;
        }
#endif

        /// <summary>
        /// Disposes the Azure Table store instance  (business logic of resources disposal)
        /// </summary>
        private void Dispose(bool disposing)
        {
            //Dispose and the finalizer may both reach this point: the release happens once
            if (Disposed)
                return;

            //The finalizer must not touch managed objects, which the collector may have already reclaimed
            if (disposing)
            {
                //The clients hold no unmanaged resources: dropping the references is the whole release
                ServiceClient = null;
                Client = null;
            }

            //Later calls on this instance return right away
            Disposed = true;
        }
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
            //The store contract takes a null graph as nothing to merge, not as an error
            if (graph != null)
            {
                try
                {
                    //Table transactions hold at most 100 entities: the graph is merged one batch at a time
                    foreach (IEnumerable<TableTransactionAction> batch in PrepareUpsertBatch(graph))
                    {
                        //The batch is applied as a single transaction of the partition
                        Response<IReadOnlyList<Response>> transactionResponse = await Client.SubmitTransactionAsync(batch);

                        //A rejected batch means part of the graph is missing: the merge cannot be reported as done
                        if (transactionResponse.GetRawResponse().IsError)
                            throw new Exception(transactionResponse.ToString());
                    }
                }
                catch (Exception ex)
                {
                    //Callers of the store only deal with store errors
                    throw new RDFStoreException("Cannot insert batch data into Azure Table store because: " + ex.Message, ex);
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
            //The store contract takes a null quadruple as nothing to add, not as an error
            if (quadruple != null)
            {
                try
                {
                    //The row key is the quadruple hash: upserting an existing quadruple replaces it instead of duplicating it
                    Response response = await Client.UpsertEntityAsync(new RDFAzureTableQuadruple(quadruple));

                    //A rejected upsert means the quadruple is not stored: the add cannot be reported as done
                    if (response.IsError)
                        throw new Exception(response.ToString());
                }
                catch (Exception ex)
                {
                    //Callers of the store only deal with store errors
                    throw new RDFStoreException("Cannot insert data into Azure Table store because: " + ex.Message, ex);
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
            //The store contract takes a null quadruple as nothing to remove, not as an error
            if (quadruple != null)
            {
                try
                {
                    //Partition and row key (the quadruple hash) address the entity directly, without any query
                    Response response = await Client.DeleteEntityAsync("RDFSHARP", quadruple.QuadrupleID.ToString(CultureInfo.InvariantCulture));

                    //Removing a quadruple which is not in the store leaves the store as requested: only other errors count
                    if (response.IsError && response.Status != (int)HttpStatusCode.NotFound)
                        throw new Exception(response.ToString());
                }
                catch (Exception ex)
                {
                    //Callers of the store only deal with store errors
                    throw new RDFStoreException("Cannot delete data from Azure Table store because: " + ex.Message, ex);
                }
            }

            //The store itself is handed back so that calls can be chained
            return this;
        }

        /// <summary>
        /// Removes the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        public override RDFStore RemoveQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => RemoveQuadruplesAsync(c, s, p, o, l).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously removes the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        public override async Task<RDFStore> RemoveQuadruplesAsync(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
        {
            #region Guards
            //An object and a literal are alternative targets of the same triple: asking for both can match nothing
            if (o != null && l != null)
                throw new RDFStoreException("Cannot access a store when both object and literals are given: they must be mutually exclusive!");
            #endregion

            try
            {
                //Only the given accessors narrow the match: none given means the whole partition
                Expression<Func<RDFAzureTableQuadruple, bool>> filter = BuildQuadrupleFilter(c, s, p, o, l);

                //The entities which satisfy the accessors are the quadruples to remove
                Pageable<RDFAzureTableQuadruple> quadruples = Client.Query(filter);

                //Table transactions hold at most 100 entities: the removal goes one batch at a time
                foreach (IEnumerable<TableTransactionAction> batch in PrepareDeleteBatch(quadruples.AsEnumerable()))
                {
                    //The batch is applied as a single transaction of the partition
                    Response<IReadOnlyList<Response>> transactionResponse = await Client.SubmitTransactionAsync(batch);

                    //A rejected batch means part of the quadruples is still there: the removal cannot be reported as done
                    if (transactionResponse.GetRawResponse().IsError)
                        throw new Exception(transactionResponse.ToString());
                }
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot delete batch data from Azure Table store because: " + ex.Message, ex);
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
            try
            {
                //Every entity of the store's partition is a quadruple to remove
                Pageable<RDFAzureTableQuadruple> quadruples = Client.Query<RDFAzureTableQuadruple>(q => string.Equals(q.PartitionKey, "RDFSHARP"));

                //Table transactions hold at most 100 entities: the clear goes one batch at a time
                foreach (IEnumerable<TableTransactionAction> batch in PrepareDeleteBatch(quadruples.AsEnumerable()))
                {
                    //The batch is applied as a single transaction of the partition
                    Response<IReadOnlyList<Response>> transactionResponse = await Client.SubmitTransactionAsync(batch);

                    //A rejected batch means part of the quadruples is still there: the clear cannot be reported as done
                    if (transactionResponse.GetRawResponse().IsError)
                        throw new Exception(transactionResponse.ToString());
                }
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot delete batch data from Azure Table store because: " + ex.Message, ex);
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
            //A null quadruple is never stored, so no request reaches the service
            if (quadruple == null)
                return false;

            try
            {
                //Partition and row key (the quadruple hash) address the entity directly: a missing one is an answer, not an error
                NullableResponse<RDFAzureTableQuadruple> response = await Client.GetEntityIfExistsAsync<RDFAzureTableQuadruple>("RDFSHARP", quadruple.QuadrupleID.ToString(CultureInfo.InvariantCulture));

                //An entity found under that key means the quadruple is stored
                return response.HasValue;
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot read data from Azure Table store because: " + ex.Message, ex);
            }
        }

        /// <summary>
        /// Selects the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        /// <exception cref="RDFStoreException"></exception>
        public override List<RDFQuadruple> SelectQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => SelectQuadruplesAsync(c,s,p,o,l).GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronously selects the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        /// <exception cref="RDFStoreException"></exception>
        public override async Task<List<RDFQuadruple>> SelectQuadruplesAsync(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
        {
            #region Guards
            //An object and a literal are alternative targets of the same triple: asking for both can match nothing
            if (o != null && l != null)
                throw new RDFStoreException("Cannot access a store when both object and literals are given: they must be mutually exclusive!");
            #endregion

            //Filled only once every page arrived, so a failure midway hands back no partial answer
            List<RDFQuadruple> selectedQuadruples = new List<RDFQuadruple>();

            try
            {
                //Only the given accessors narrow the match: none given means the whole partition
                Expression<Func<RDFAzureTableQuadruple, bool>> filter = BuildQuadrupleFilter(c, s, p, o, l);

                //The entities which satisfy the accessors are the quadruples to give back, fetched page by page
                AsyncPageable<RDFAzureTableQuadruple> quadruples = Client.QueryAsync(filter);

                //Entities are collected as rows so that the core quadruple parser decides by flavor
                //whether the object is a resource or a literal (an IRI-looking literal stays a literal),
                //hence the table has the column order and names that the parser reads from a data reader
                DataTable fetchedQuadruplesTable = new DataTable();
                fetchedQuadruplesTable.Columns.Add("TripleFlavor", typeof(int));
                fetchedQuadruplesTable.Columns.Add("Context", typeof(string));
                fetchedQuadruplesTable.Columns.Add("Subject", typeof(string));
                fetchedQuadruplesTable.Columns.Add("Predicate", typeof(string));
                fetchedQuadruplesTable.Columns.Add("Object", typeof(string));

                //The enumerator is driven by hand to read the pages of the service asynchronously
                IAsyncEnumerator<RDFAzureTableQuadruple> quadruplesEnum = quadruples.GetAsyncEnumerator();
                try
                {
                    //Each entity becomes one row, its fields in the order of the table's columns
                    while (await quadruplesEnum.MoveNextAsync())
                        fetchedQuadruplesTable.Rows.Add(quadruplesEnum.Current.F, quadruplesEnum.Current.C, quadruplesEnum.Current.S, quadruplesEnum.Current.P, quadruplesEnum.Current.O);
                }
                finally
                {
                    //The enumerator is released even when a page fails to arrive
                    await quadruplesEnum.DisposeAsync();
                }

                //Quadruples are materialized with the same rules the relational stores apply
                using (DataTableReader fetchedQuadruples = fetchedQuadruplesTable.CreateDataReader())
                {
                    while (fetchedQuadruples.Read())
                        selectedQuadruples.Add(RDFStoreUtilities.ParseQuadruple(fetchedQuadruples));
                }
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot read data from Azure Table store because: " + ex.Message, ex);
            }

            return selectedQuadruples;
        }

        /// <summary>
        /// Asynchronously counts the Azure Table service quadruples
        /// </summary>
        private async Task<long> GetQuadruplesCountAsync()
        {
            //Any failure of the count is reported as -1 rather than as an exception
            try
            {
                //Every entity of the store's partition is a quadruple: only the row key is fetched, since the terms are not needed to count
                AsyncPageable<RDFAzureTableQuadruple> quadruples = Client.QueryAsync<RDFAzureTableQuadruple>(
                    qent => string.Equals(qent.PartitionKey, "RDFSHARP"), select: SelectColumns);

                long quadruplesCount = 0;

                //The enumerator is driven by hand to read the pages of the service asynchronously
                IAsyncEnumerator<RDFAzureTableQuadruple> quadruplesEnum = quadruples.GetAsyncEnumerator();
                try
                {
                    //Each entity of the pages is one quadruple
                    while (await quadruplesEnum.MoveNextAsync())
                        quadruplesCount++;
                }
                finally
                {
                    //The enumerator is released even when a page fails to arrive
                    await quadruplesEnum.DisposeAsync();
                }

                return quadruplesCount;
            }
            catch
            {
                //The property contract reports an unreadable count as -1
                return -1L;
            }
        }
        #endregion

        #endregion

        /// <summary>
        /// Builds a LINQ filter expression for the given combination of CSPOL accessors
        /// </summary>
        private static Expression<Func<RDFAzureTableQuadruple, bool>> BuildQuadrupleFilter(RDFContext c, RDFResource s, RDFResource p, RDFResource o, RDFLiteral l)
        {
            //The expression tree is translated by the Azure SDK, so RDF terms with quotes (e.g. "O'Brien") never corrupt an OData filter string
            ParameterExpression quadrupleParameter = Expression.Parameter(typeof(RDFAzureTableQuadruple), "q");

            //The partition of the store is always part of the match, which is then narrowed by the given accessors
            Expression body = StringEqual(quadrupleParameter, nameof(RDFAzureTableQuadruple.PartitionKey), "RDFSHARP");

            //Field C holds the context of the quadruple
            if (c != null)
                body = Expression.AndAlso(body, StringEqual(quadrupleParameter, nameof(RDFAzureTableQuadruple.C), c.ToString()));

            //Field S holds the subject of the quadruple
            if (s != null)
                body = Expression.AndAlso(body, StringEqual(quadrupleParameter, nameof(RDFAzureTableQuadruple.S), s.ToString()));

            //Field P holds the predicate of the quadruple
            if (p != null)
                body = Expression.AndAlso(body, StringEqual(quadrupleParameter, nameof(RDFAzureTableQuadruple.P), p.ToString()));

            //Field O holds the object of the quadruple, here a resource
            if (o != null)
            {
                //Resource and literal texts share the same field: the flavor keeps a literal from matching a resource
                body = Expression.AndAlso(body, StringEqual(quadrupleParameter, nameof(RDFAzureTableQuadruple.O), o.ToString()));
                body = Expression.AndAlso(body, IntEqual(quadrupleParameter, nameof(RDFAzureTableQuadruple.F), (int)RDFModelEnums.RDFTripleFlavors.SPO));
            }

            //Field O holds the literal too, since a quadruple has either an object or a literal
            if (l != null)
            {
                //Resource and literal texts share the same field: the flavor keeps a resource from matching a literal
                body = Expression.AndAlso(body, StringEqual(quadrupleParameter, nameof(RDFAzureTableQuadruple.O), l.ToString()));
                body = Expression.AndAlso(body, IntEqual(quadrupleParameter, nameof(RDFAzureTableQuadruple.F), (int)RDFModelEnums.RDFTripleFlavors.SPL));
            }

            //The conjunction of the partition and the given accessors, in the lambda shape the table client accepts
            return Expression.Lambda<Func<RDFAzureTableQuadruple, bool>>(body, quadrupleParameter);
        }

        /// <summary>
        /// Builds the condition that a string property of the quadruple equals the given value
        /// </summary>
        private static Expression StringEqual(ParameterExpression param, string propertyName, string value)
            => Expression.Equal(Expression.Property(param, propertyName), Expression.Constant(value, typeof(string)));

        /// <summary>
        /// Builds the condition that an integer property of the quadruple equals the given value
        /// </summary>
        private static Expression IntEqual(ParameterExpression param, string propertyName, int value)
            => Expression.Equal(Expression.Property(param, propertyName), Expression.Constant(value, typeof(int)));

        #region Utilities

        /// <summary>
        /// Chunks the triples of the given graph into upsert batches of 100 entities
        /// </summary>
        private static IEnumerable<IEnumerable<TableTransactionAction>> PrepareUpsertBatch(RDFGraph graph)
        {
            //Every triple of the graph lands in the graph's context
            RDFContext graphContext = new RDFContext(graph.Context);

            //Table transactions accept at most 100 entities
            List<TableTransactionAction> batch = new List<TableTransactionAction>(100);

            //One upsert per triple, its row key being the quadruple hash
            foreach (RDFTriple triple in graph)
            {
                //UpsertReplace makes a repeated triple overwrite its entity instead of failing or duplicating
                batch.Add(new TableTransactionAction(TableTransactionActionType.UpsertReplace,
                    new RDFAzureTableQuadruple(new RDFQuadruple(graphContext, triple))));

                //A full batch is handed to the caller, which submits it before the next one is prepared
                if (batch.Count == 100)
                {
                    yield return batch;

                    //The submitted batch is not reused: the next triples start a fresh one
                    batch = new List<TableTransactionAction>(100);
                }
            }

            //The triples left over after the last full batch still have to be merged
            if (batch.Count > 0)
                yield return batch;
        }

        /// <summary>
        /// Chunks the given entities into delete batches of 100 items
        /// </summary>
        private static IEnumerable<IEnumerable<TableTransactionAction>> PrepareDeleteBatch(IEnumerable<RDFAzureTableQuadruple> quadruples)
        {
            //Table transactions accept at most 100 entities
            List<TableTransactionAction> batch = new List<TableTransactionAction>(100);

            //One deletion per entity found by the query
            foreach (RDFAzureTableQuadruple quadruple in quadruples)
            {
                //The fetched entity carries the partition key, row key and ETag that the deletion needs
                batch.Add(new TableTransactionAction(TableTransactionActionType.Delete, quadruple));

                //A full batch is handed to the caller, which submits it before the next one is prepared
                if (batch.Count == 100)
                {
                    yield return batch;

                    //The submitted batch is not reused: the next entities start a fresh one
                    batch = new List<TableTransactionAction>(100);
                }
            }

            //The entities left over after the last full batch still have to be deleted
            if (batch.Count > 0)
                yield return batch;
        }

        #endregion
    }
}