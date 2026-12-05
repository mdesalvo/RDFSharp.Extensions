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
using RDFSharp.Store;
using System;
using System.Globalization;

namespace RDFSharp.Extensions.AzureTable
{
    /// <summary>
    /// Represents an RDFQuadruple stored in Azure Table service
    /// </summary>
    public sealed class RDFAzureTableQuadruple : ITableEntity
    {
        #region Properties

        /// <summary>
        /// PartitionKey
        /// </summary>
        public string PartitionKey { get; set; } = "RDFSHARP";

        /// <summary>
        /// RowKey
        /// </summary>
        public string RowKey { get; set; }

        /// <summary>
        /// Timestamp
        /// </summary>
        public DateTimeOffset? Timestamp { get; set; }

        /// <summary>
        /// ETag
        /// </summary>
        public ETag ETag { get; set; }

        /// <summary>
        /// Context of the quadruple
        /// </summary>
        public string C { get; set; }

        /// <summary>
        /// Subject of the quadruple
        /// </summary>
        public string S { get; set; }

        /// <summary>
        /// Predicate of the quadruple
        /// </summary>
        public string P { get; set; }

        /// <summary>
        /// Object/Literal of the quadruple
        /// </summary>
        public string O { get; set; }

        /// <summary>
        /// Flavor of the quadruple (SPO=1, SPL=2)
        /// </summary>
        public int F { get; set; }

        #endregion

        #region Ctors

        /// <summary>
        /// Builds an empty entity that the table client fills field by field
        /// </summary>
        public RDFAzureTableQuadruple() { }

        /// <summary>
        /// Builds an entity from the given quadruple
        /// </summary>
        public RDFAzureTableQuadruple(RDFQuadruple quadruple)
        {
            #region Guards
            //An entity cannot be built from a missing quadruple
            if (quadruple == null)
                throw new RDFStoreException("Cannot create Azure Table quadruple because given \"quadruple\" parameter is null");
            #endregion

            //The quadruple hash is the row key: the same quadruple always lands on the same entity
            RowKey = quadruple.QuadrupleID.ToString(CultureInfo.InvariantCulture);

            //Terms are stored in the textual form that the core quadruple parser reads back
            C = quadruple.Context.ToString();
            S = quadruple.Subject.ToString();
            P = quadruple.Predicate.ToString();
            O = quadruple.Object.ToString();

            //The flavor is stored as its number so that the object text can be read back as a resource or a literal
            F = (int)quadruple.TripleFlavor;
        }

        #endregion
    }
}