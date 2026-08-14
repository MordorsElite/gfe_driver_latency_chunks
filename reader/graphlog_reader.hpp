/**
 * Copyright (C) 2019 Dean De Leo, email: dleo[at]cwi.nl
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

#pragma once

#include "reader.hpp"

#include <cstddef>
#include <cstdint>
#include <fstream>
#include <memory>
#include <string>
#include <unordered_map>

namespace gfe::graph { class WeightedEdge; } // forward decl.

namespace gfe::reader::graphlog {

/**
 * A graphlog file consists of multiple sections of content:
 * 1- First is the header, which contains all the metadata and the properties stored by the generator. This is in plain format and it is similar to
 *    a java .properties file with each properties stored as `key = value'. Use the global function graphlog::parse_properties(path_file) to read
 *    the properties from the file
 * 2- There are two compressed sections for the vertices, one is for the final and the other is for the temporary vertices of the graph. Final vertices
 *    are present in the original graph used to create the log, while temporary vertices are artificial entities created by the generator to make some
 *    noise (and gaps) in the update process. At the end of an update, these `temporary' vertices need to be removed.
 * 3- Finally there are `internal.edges.num_blocks' compressed sections consisting of updates. Each section consists of three arrays, one for the sources,
 *    one for the destinations, and one for the weights. A weight has the value -1 if the update represents a deletion, 0 if the weight is not specified
 *    and >0 if the weight is the same of the original graph.
 */

// A `graphlog' contains a set of properties, stored in plain format as "name = value". We represent these properties in an hash table.
using Properties = std::unordered_map<std::string, std::string>;

// Read the properties from the given file
Properties parse_properties(const std::string& path_graphlog);

// Read the properties from the given handle
Properties parse_properties(std::fstream& handle);

// Set the current position of the handle at the start of the given section
enum class Section { VTX_FINAL, VTX_TEMP, EDGES };

/*****************************************************************************
 *                                                                           *
 *  Utility                                                                   *
 *                                                                           *
 *****************************************************************************/

// Set the current position of the handle at the start of the given section
// (implementation exists in the .cpp; this header keeps the declaration consistent)
void set_marker(const Properties& properties, std::fstream& handle, Section section);

/*****************************************************************************
 *                                                                           *
 *  Properties helpers / Vertex section loaders                              *
 *                                                                           *
 *****************************************************************************/

// Load the vertices from the file (raw-DEFLATE member), already positioned
// at the correct marker by the constructor (it seeks internally).
class VertexLoader {
public:
    // Initialise the loader with the handle positioned at the correct file region.
    // marker_pos and num_vertices describe which DEFLATE member to read and how many uint64_t values it should decode.
    VertexLoader(std::fstream& handle,
                  uint64_t marker_pos,
                  uint64_t num_vertices,
                  uint64_t in_buf_sz = (1ull << 20));

    // Load the vertices in `array`. Return the number of vertices loaded, or 0 if the iterator has been depleted.
    // array_sz is the number of uint64_t capacity available in `array`.
    uint64_t load(uint64_t* array, uint64_t array_sz);

private:
    // Re-position the handle at the start of the required compressed member.
    void set_marker_direct();

    std::fstream& m_handle;

    // Decoder used to read ONE raw-DEFLATE member into the output buffer.
    class RawDeflateReader2;
    RawDeflateReader2* m_reader_ptr;

    uint64_t m_marker_pos;
    uint64_t m_num_vertices;
};

// Read the vertices from the given graph by decompressing the full vertex array for
// the requested section (final or temporary) and then serving one vertex at the time.
class VertexReader {
public:
    // Initialise the reader. It opens the file, seeks to the appropriate section via properties,
    // decompresses the whole vertex array, and buffers it for incremental reads.
    VertexReader(const std::string& path, Properties properties, Section which);

    // Read one vertex at the time. Returns false when no more vertices exist.
    bool read_vertex(uint64_t& out_vertex);

private:
    std::fstream m_handle;
    std::unique_ptr<uint64_t[]> m_buffer;
    uint64_t m_position;
    uint64_t m_buffer_size;
};

/*****************************************************************************
 *                                                                           *
 *  Edge decoding                                                             *
 *                                                                           *
 *****************************************************************************/

// Iterate over an edge at the time from a block of edges
// The block layout is:
//   sources[0..n-1] | destinations[0..n-1] | weights[0..n-1] (weights are stored as double)
class EdgeBlockReader {
public:
    // Create a dummy reader
    EdgeBlockReader();

    // Create a new instance to iterate over the decoded block returned by EdgeBlockLoader
    EdgeBlockReader(std::shared_ptr<uint64_t[]> block, uint64_t num_edges);

    // Destructor
    ~EdgeBlockReader();

    // Check whether there are more edges to read
    bool has_next() const;

    // Read one edge at the time
    bool read_edge(gfe::graph::WeightedEdge& edge);

private:
    std::shared_ptr<uint64_t[]> m_ptr_block; // the block of edges
    uint64_t m_position;                     // the current position in the block
    uint64_t m_num_edges;                    // the total number of edges in the current block
};

// Load one block of edges at the time.
// Each load_next() decompresses ONE raw-DEFLATE member into a buffer that exactly contains
// 3 arrays (sources, destinations, weights) for the edges of the current block.
class EdgeBlockLoader {
public:
    // Create a new loader. The underlying handle is used as an input stream.
    // edges_begin_marker selects the start of the first edges member;
    // edges_per_block is the number of edges expected per member decode;
    // total_edges is the overall number of edges in the log.
    EdgeBlockLoader(std::fstream& handle,
                     uint64_t edges_begin_marker,
                     uint64_t edges_per_block,
                     uint64_t total_edges,
                     uint64_t in_buf_sz = (1ull << 20));

    // Load the next block of edges.
    // Returns an empty block (nullptr block, num_edges=0) when there are no more edges.
    EdgeBlockReader load_next();

private:
    std::fstream& m_handle;

    // Decoder used to read ONE raw-DEFLATE member into the output buffer.
    class RawDeflateReader2;
    RawDeflateReader2* m_reader_ptr;

    uint64_t m_edges_per_block;
    uint64_t m_total_edges;
    uint64_t m_decoded_edges;
};

// Read one edge at the time from a graphlog file.
// It advances across decompressed blocks produced by EdgeBlockLoader.
class EdgeReader : public ::gfe::reader::Reader {
public:
    // Create a new reader for the given path, using the provided graphlog properties
    EdgeReader(const std::string& path, Properties properties);

    // Destructor
    ~EdgeReader() override;

    // Retrieve the next edge of the file. Returns true if an edge has been read, false if we reached the end.
    bool read(gfe::graph::WeightedEdge& edge) override;

    // alias for read()
    bool read_edge(gfe::graph::WeightedEdge& edge);

    // All graphlog graphs are currently undirected only
    bool is_directed() const override;

private:
    std::fstream m_handle;
    std::unique_ptr<EdgeBlockLoader> m_loader;
    EdgeBlockReader m_current_block;
};

} // namespace gfe::reader::graphlog
