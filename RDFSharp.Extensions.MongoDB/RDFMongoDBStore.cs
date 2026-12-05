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

using MongoDB.Bson;
using MongoDB.Driver;
using RDFSharp.Model;
using RDFSharp.Store;
using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Threading.Tasks;

namespace RDFSharp.Extensions.MongoDB
{
    /// <summary>
    /// RDFMongoDBStore represents a RDFStore backed on MongoDB engine
    /// </summary>
#if NET8_0_OR_GREATER
    public sealed class RDFMongoDBStore : RDFStore, IDisposable, IAsyncDisposable
#else
    public sealed class RDFMongoDBStore : RDFStore, IDisposable
#endif
    {
        #region Properties
        /// <summary>
        /// Count of the MongoDB database quadruples (-1 in case of errors)
        /// </summary>
        public override long QuadruplesCount
            => GetQuadruplesCountAsync().GetAwaiter().GetResult();

        /// <summary>
        /// Asynchronous count of the MongoDB database quadruples (-1 in case of errors)
        /// </summary>
        public override Task<long> QuadruplesCountAsync
            => GetQuadruplesCountAsync();

        /// <summary>
        /// Client to handle underlying MongoDB database
        /// </summary>
        private IMongoClient Client { get; set; }

        /// <summary>
        /// Collection storing the quadruples of the store
        /// </summary>
        private IMongoCollection<RDFMongoDBQuadruple> Collection { get; set; }

        /// <summary>
        /// Name of underlying MongoDB database
        /// </summary>
        private string DatabaseName { get; }

        /// <summary>
        /// Addresses of the servers backing the underlying MongoDB client
        /// </summary>
        private string ServerAddresses { get; set; }

        /// <summary>
        /// Flag indicating that the MongoDB store instance has already been disposed
        /// </summary>
        private bool Disposed { get; set; }
        #endregion

        #region Ctors
        /// <summary>
        /// Default-ctor to build a MongoDB store instance with given connection string
        /// </summary>
        public RDFMongoDBStore(string mongoConnectionString, string databaseName="rdfsharp")
        {
            #region Guards
            //Without a connection string the client has no server to talk to
            if (string.IsNullOrEmpty(mongoConnectionString))
                throw new RDFStoreException("Cannot connect to MongoDB store because: given \"mongoConnectionString\" parameter is null or empty.");
            //The quadruples live in a named database: an empty name would not select any
            if (string.IsNullOrEmpty(databaseName))
                throw new RDFStoreException("Cannot connect to MongoDB store because: given \"databaseName\" parameter is null or empty.");
            #endregion

            //The client pools its connections and tolerates concurrent calls: one instance serves every operation of the store
            Client = new MongoClient(mongoConnectionString);

            //A wrong address or wrong credentials must fail at construction rather than at the first operation
            try
            {
                //The client connects lazily: a ping is what actually reaches the server and the database
                Client.GetDatabase(databaseName).RunCommand<BsonDocument>(new BsonDocument("ping", 1));

                //The server addresses take part in the store identity (see ToString)
                ServerAddresses = string.Join(",", Client.Settings.Servers.Select(server => $"{server.Host}:{server.Port}"));
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot connect to MongoDB store because: " + ex.Message, ex);
            }

            //The database name is part of the store identity, so it must be set before the identity is computed
            DatabaseName = databaseName;

            //Every quadruple of the store is a document of this one collection
            Collection = Client.GetDatabase(databaseName).GetCollection<RDFMongoDBQuadruple>("quadruples");

            //Provider tag and identity hash let the core tell this store apart from any other one
            StoreType = "MONGODB";
            StoreID = RDFModelUtilities.CreateHash(ToString());

            //Dispose reads the flag to release the store only once
            Disposed = false;

            //Indexes on context, subject, predicate and object keep the lookups of the store from scanning the whole collection
            InitializeStoreAsync().GetAwaiter().GetResult();
        }

        /// <summary>
        /// Destroys the MongoDB store instance
        /// </summary>
        ~RDFMongoDBStore()
            => Dispose(false);
        #endregion

        #region Interfaces
        /// <summary>
        /// Gives the string representation of the MongoDB store
        /// </summary>
        public override string ToString()
            => $"{base.ToString()}|SERVERS={ServerAddresses}|DATABASE={DatabaseName}";

        /// <summary>
        /// Disposes the MongoDB store instance
        /// </summary>
        public void Dispose()
        {
            //An explicit disposal releases the references to the client
            Dispose(true);

            //Disposal already ran, so the collector can skip the finalizer
            GC.SuppressFinalize(this);
        }

#if NET8_0_OR_GREATER
        /// <summary>
        /// Asynchronously disposes the MongoDB store (IAsyncDisposable)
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
        /// Disposes the MongoDB store instance (business logic of resources disposal)
        /// </summary>
        private void Dispose(bool disposing)
        {
            //Dispose and the finalizer may both reach this point: the release happens once
            if (Disposed)
                return;

            //The finalizer must not touch managed objects, which the collector may have already reclaimed
            if (disposing)
            {
                //The MongoDB driver's client does not own unmanaged resources requiring explicit
                //disposal (its connection pool is reclaimed by the runtime): only remove references
                Client = null;
                Collection = null;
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
                //Every triple of the graph lands in the graph's context
                RDFContext graphContext = new RDFContext(graph.Context);

                //Merge is executed as a single upsert bulk-write, since the driver natively
                //supports it and each replacement is idempotent (keyed on QuadrupleID)
                List<WriteModel<RDFMongoDBQuadruple>> upsertBatch = new List<WriteModel<RDFMongoDBQuadruple>>();

                foreach (RDFTriple triple in graph)
                {
                    //The triple becomes a quadruple of the graph's context, whose hash keys the upsert
                    RDFMongoDBQuadruple mongoQuadruple = new RDFMongoDBQuadruple(new RDFQuadruple(graphContext, triple));

                    //Replacing by QuadrupleID makes a repeated triple overwrite itself instead of duplicating
                    upsertBatch.Add(new ReplaceOneModel<RDFMongoDBQuadruple>(
                        Builders<RDFMongoDBQuadruple>.Filter.Eq(q => q.QuadrupleID, mongoQuadruple.QuadrupleID), mongoQuadruple) { IsUpsert = true });
                }

                //An empty graph needs no round trip to the server
                if (upsertBatch.Count > 0)
                {
                    try
                    {
                        //Upserts are independent of each other, so the server needs no ordering between them
                        await Collection.BulkWriteAsync(upsertBatch, new BulkWriteOptions { IsOrdered = false });
                    }
                    catch (Exception ex)
                    {
                        //Callers of the store only deal with store errors
                        throw new RDFStoreException("Cannot insert batch data into MongoDB store because: " + ex.Message, ex);
                    }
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
                    //The document form of the quadruple is what the collection stores
                    RDFMongoDBQuadruple mongoQuadruple = new RDFMongoDBQuadruple(quadruple);

                    //Upsert-by-QuadrupleID gives the same idempotency of a MERGE: adding an
                    //already existing quadruple is a no-op replacement, never a duplicate
                    await Collection.ReplaceOneAsync(
                        Builders<RDFMongoDBQuadruple>.Filter.Eq(q => q.QuadrupleID, mongoQuadruple.QuadrupleID), mongoQuadruple, new ReplaceOptions { IsUpsert = true });
                }
                catch (Exception ex)
                {
                    //Callers of the store only deal with store errors
                    throw new RDFStoreException("Cannot insert data into MongoDB store because: " + ex.Message, ex);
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
                    //The quadruple hash is the document key, so at most one document matches
                    await Collection.DeleteOneAsync(Builders<RDFMongoDBQuadruple>.Filter.Eq(q => q.QuadrupleID, quadruple.QuadrupleID));
                }
                catch (Exception ex)
                {
                    //Callers of the store only deal with store errors
                    throw new RDFStoreException("Cannot delete data from MongoDB store because: " + ex.Message, ex);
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
                //Only the given accessors narrow the match: none given means every document
                FilterDefinition<RDFMongoDBQuadruple> filter = BuildQuadrupleFilter(c, s, p, o, l);

                //Every document which satisfies the accessors is one quadruple to remove
                await Collection.DeleteManyAsync(filter);
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot delete data from MongoDB store because: " + ex.Message, ex);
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
                //The collection is owned by the store: every document in it is a quadruple to remove
                await Collection.DeleteManyAsync(Builders<RDFMongoDBQuadruple>.Filter.Empty);
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot delete data from MongoDB store because: " + ex.Message, ex);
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
            //A null quadruple is never stored, so no request reaches the server
            if (quadruple == null)
                return false;

            try
            {
                //The quadruple hash is the document key: one match is enough to answer, so the count stops there
                long matchingCount = await Collection.CountDocumentsAsync(
                    Builders<RDFMongoDBQuadruple>.Filter.Eq(q => q.QuadrupleID, quadruple.QuadrupleID), new CountOptions { Limit = 1 });

                return matchingCount > 0;
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot read data from MongoDB store because: " + ex.Message, ex);
            }
        }

        /// <summary>
        /// Selects the quadruples which satisfy the given CSPOL accessors (null values are wildcards and Object excludes Literal)
        /// </summary>
        /// <exception cref="RDFStoreException"></exception>
        public override List<RDFQuadruple> SelectQuadruples(RDFContext c=null, RDFResource s=null, RDFResource p=null, RDFResource o=null, RDFLiteral l=null)
            => SelectQuadruplesAsync(c, s, p, o, l).GetAwaiter().GetResult();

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

            //Filled only once every match arrived, so a failure midway hands back no partial answer
            List<RDFQuadruple> selectedQuadruples = new List<RDFQuadruple>();

            try
            {
                //Only the given accessors narrow the match: none given means every document
                FilterDefinition<RDFMongoDBQuadruple> filter = BuildQuadrupleFilter(c, s, p, o, l);

                //The documents which satisfy the accessors are the quadruples to give back
                List<RDFMongoDBQuadruple> mongoQuadruples = await Collection.Find(filter).ToListAsync();

                //Rows are parsed by the core quadruple parser so that the flavor decides whether
                //the object is a resource or a literal (an IRI-looking literal stays a literal),
                //hence the table has the column order and names that the parser reads from a data reader
                DataTable fetchedQuadruplesTable = new DataTable();
                fetchedQuadruplesTable.Columns.Add("TripleFlavor", typeof(int));
                fetchedQuadruplesTable.Columns.Add("Context", typeof(string));
                fetchedQuadruplesTable.Columns.Add("Subject", typeof(string));
                fetchedQuadruplesTable.Columns.Add("Predicate", typeof(string));
                fetchedQuadruplesTable.Columns.Add("Object", typeof(string));

                //Each document becomes one row, its fields in the order of the table's columns
                foreach (RDFMongoDBQuadruple mongoQuadruple in mongoQuadruples)
                    fetchedQuadruplesTable.Rows.Add(mongoQuadruple.TripleFlavor, mongoQuadruple.Context, mongoQuadruple.Subject, mongoQuadruple.Predicate, mongoQuadruple.Object);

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
                throw new RDFStoreException("Cannot read data from MongoDB store because: " + ex.Message, ex);
            }

            return selectedQuadruples;
        }

        /// <summary>
        /// Asynchronously counts the MongoDB database quadruples
        /// </summary>
        private async Task<long> GetQuadruplesCountAsync()
        {
            //Any failure of the count is reported as -1 rather than as an exception
            try
            {
                //The collection holds nothing but the store's quadruples
                return await Collection.CountDocumentsAsync(Builders<RDFMongoDBQuadruple>.Filter.Empty);
            }
            catch
            {
                //The property contract reports an unreadable count as -1
                return -1;
            }
        }
        #endregion

        #region Helpers
        /// <summary>
        /// Builds a MongoDB filter definition from the given CSPOL combination
        /// </summary>
        private static FilterDefinition<RDFMongoDBQuadruple> BuildQuadrupleFilter(RDFContext c, RDFResource s, RDFResource p, RDFResource o, RDFLiteral l)
        {
            //The builder composes the typed conditions below: RDF terms never enter the filter as query text
            FilterDefinitionBuilder<RDFMongoDBQuadruple> filterBuilder = Builders<RDFMongoDBQuadruple>.Filter;

            //Starting from the match-all filter, each given accessor only narrows it
            FilterDefinition<RDFMongoDBQuadruple> filter = filterBuilder.Empty;

            //The context field matches the textual form the quadruple was stored with
            if (c != null)
                filter &= filterBuilder.Eq(q => q.Context, c.ToString());

            //The subject field matches the textual form the quadruple was stored with
            if (s != null)
                filter &= filterBuilder.Eq(q => q.Subject, s.ToString());

            //The predicate field matches the textual form the quadruple was stored with
            if (p != null)
                filter &= filterBuilder.Eq(q => q.Predicate, p.ToString());

            //The object field matches the textual form the resource was stored with
            if (o != null)
            {
                //Resource and literal texts share the same field: the flavor keeps a literal from matching a resource
                filter &= filterBuilder.Eq(q => q.Object, o.ToString());
                filter &= filterBuilder.Eq(q => q.TripleFlavor, (int)RDFModelEnums.RDFTripleFlavors.SPO);
            }

            //The object field holds literals too, matched by the textual form they were stored with
            if (l != null)
            {
                //Resource and literal texts share the same field: the flavor keeps a resource from matching a literal
                filter &= filterBuilder.Eq(q => q.Object, l.ToString());
                filter &= filterBuilder.Eq(q => q.TripleFlavor, (int)RDFModelEnums.RDFTripleFlavors.SPL);
            }

            return filter;
        }
        #endregion

        #region Diagnostics
        /// <summary>
        /// Initializes the underlying MongoDB collection
        /// </summary>
        private async Task InitializeStoreAsync()
        {
            try
            {
                //One index per accessor of the CSPOL patterns: the object one is paired with the flavor, which every object condition carries
                await Collection.Indexes.CreateManyAsync(new[]
                {
                    new CreateIndexModel<RDFMongoDBQuadruple>(
                        Builders<RDFMongoDBQuadruple>.IndexKeys.Ascending(q => q.Context),
                        new CreateIndexOptions { Name = "ctxIdx" }),
                    new CreateIndexModel<RDFMongoDBQuadruple>(
                        Builders<RDFMongoDBQuadruple>.IndexKeys.Ascending(q => q.Subject),
                        new CreateIndexOptions { Name = "subjIdx" }),
                    new CreateIndexModel<RDFMongoDBQuadruple>(
                        Builders<RDFMongoDBQuadruple>.IndexKeys.Ascending(q => q.Predicate),
                        new CreateIndexOptions { Name = "predIdx" }),
                    new CreateIndexModel<RDFMongoDBQuadruple>(
                        Builders<RDFMongoDBQuadruple>.IndexKeys.Ascending(q => q.Object).Ascending(q => q.TripleFlavor),
                        new CreateIndexOptions { Name = "objFlavorIdx" })
                });
            }
            catch (Exception ex)
            {
                //Callers of the store only deal with store errors
                throw new RDFStoreException("Cannot prepare MongoDB store because: " + ex.Message, ex);
            }
        }
        #endregion

        #endregion
    }
}