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

using Amazon.DynamoDBv2.DataModel;
using RDFSharp.Store;

namespace RDFSharp.Extensions.AmazonDynamo
{
    /// <summary>
    /// Represents an RDFQuadruple stored in Amazon DynamoDB
    /// </summary>
    [DynamoDBTable(TableName)]
    public sealed class RDFAmazonDynamoQuadruple
    {
        #region Properties

        /// <summary>
        /// Name of the table storing the quadruples, shared by the entity mapping and the store's own requests
        /// </summary>
        internal const string TableName = "Quadruples";

        /// <summary>
        /// Identifier of the quadruple (hash key)
        /// </summary>
        [DynamoDBHashKey]
        public long ID { get; set; }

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
        /// Builds an empty entity that the DynamoDB context fills attribute by attribute
        /// </summary>
        public RDFAmazonDynamoQuadruple() { }

        /// <summary>
        /// Builds an entity from the given quadruple
        /// </summary>
        public RDFAmazonDynamoQuadruple(RDFQuadruple quadruple)
        {
            #region Guards
            //An entity cannot be built from a missing quadruple
            if (quadruple == null)
                throw new RDFStoreException("Cannot create Amazon DynamoDB quadruple because given \"quadruple\" parameter is null");
            #endregion

            //The quadruple hash is the hash key: the same quadruple always lands on the same item
            ID = quadruple.QuadrupleID;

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