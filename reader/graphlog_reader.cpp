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

#include "graphlog_reader.hpp"

#include <vector>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <regex>
#include <stdexcept>
#include "zlib.h"

#include "common/filesystem.hpp"
#include "graph/edge.hpp"
#include "configuration.hpp"

using namespace std;

#undef CURRENT_ERROR_TYPE
#define CURRENT_ERROR_TYPE ::gfe::reader::ReaderError

namespace gfe::reader {

/*****************************************************************************
 *                                                                           *
 *  Debug                                                                    *
 *                                                                           *
 *****************************************************************************/
//#define DEBUG
#define COUT_DEBUG_FORCE(msg) { std::cout << "[Graphlog::" << __FUNCTION__ << "] " << msg << std::endl; }
#if defined(DEBUG)
    #define COUT_DEBUG(msg) COUT_DEBUG_FORCE(msg)
#else
    #define COUT_DEBUG(msg)
#endif

/*****************************************************************************
 *                                                                           *
 *  Properties                                                               *
 *                                                                           *
 *****************************************************************************/
namespace graphlog {

Properties parse_properties(const std::string& path_graphlog){
    if(!common::filesystem::file_exists(path_graphlog)) ERROR("The given file does not exist: " << path_graphlog);
    fstream handle{path_graphlog, ios_base::in | ios_base::binary};
    if(!handle.good()) ERROR("Cannot open the file: " << path_graphlog);
    Properties properties = parse_properties(handle);
    handle.close();

    return properties;
}

// Read the properties from the given handle
Properties parse_properties(std::fstream& handle){
    Properties properties;
    string line;
    getline(handle, line);
    if(line != "# GRAPHLOG") ERROR("Missing magic header '# GRAPHLOG'");

    regex pattern { "^\\s*([A-Za-z0-9_.-]+?)\\s*=\\s*([^#\n]+?)\\s*" };
    while(!handle.eof()){
        string line;
        getline(handle, line);
        if(line == "__BINARY_SECTION_FOLLOWS") break; // done

        smatch matches;
        if ( regex_match(line, matches, pattern) ) { // side effect => populate matches
            string key = matches[1];
            string value = matches[2];

            properties[key] = value;
        }
    }

    return properties;
}

void set_marker(const Properties& properties, std::fstream& handle, Section section){
    Properties::const_iterator property;

    switch(section){
    case Section::VTX_FINAL:
        property = properties.find("internal.vertices.final.begin");
        break;
    case Section::VTX_TEMP:
        property = properties.find("internal.vertices.temporary.begin");
        break;
    case Section::EDGES:
        property = properties.find("internal.edges.begin");
        break;
    }

    if(property == properties.end()) ERROR("Missing required property");

    handle.clear(); // if eof() -> clear the flags
    handle.seekg(static_cast<std::streamoff>(std::stoull(property->second)), ios_base::beg);
}

} // namespace graphlog

/*****************************************************************************
 *                                                                           *
 *  VertexLoader                                                             *
 *                                                                           *
 *****************************************************************************/
namespace graphlog {

class VertexLoader {
public:
    VertexLoader(std::fstream& handle,
                  uint64_t marker_pos,
                  uint64_t num_vertices,
                  uint64_t in_buf_sz = (1ull << 20))
        : m_handle(handle),
          m_reader(handle, in_buf_sz),
          m_marker_pos(marker_pos),
          m_num_vertices(num_vertices) {}

    uint64_t load(uint64_t* array, uint64_t array_sz) {
        if (!array || array_sz == 0) return 0;
        if (array_sz < m_num_vertices) ERROR("VertexLoader: output array too small");

        set_marker_direct();
        size_t out_bytes = static_cast<size_t>(m_num_vertices * sizeof(uint64_t));
        m_reader.read_member_exact(reinterpret_cast<uint8_t*>(array), out_bytes);
        return m_num_vertices;
    }

private:
    void set_marker_direct() {
        m_handle.clear();
        m_handle.seekg(static_cast<std::streamoff>(m_marker_pos), ios_base::beg);
    }

    std::fstream& m_handle;
    RawDeflateReader2 m_reader;
    uint64_t m_marker_pos;
    uint64_t m_num_vertices;
};

} // namespace graphlog

/*****************************************************************************
 *                                                                           *
 *  VertexReader                                                             *
 *                                                                           *
 *****************************************************************************/

namespace graphlog {

VertexReader::VertexReader {
public:
    VertexReader(const std::string& path, Properties properties, Section which)
        : m_handle(), m_buffer(), m_position(0), m_buffer_size(0)
    {
        m_handle.open(path, ios_base::in | ios_base::binary);
        if(!m_handle.good()) ERROR("Cannot open graphlog file");

        uint64_t marker = std::stoull(properties[which == Section::VTX_FINAL ? "internal.vertices.final.begin"
                                                     : "internal.vertices.temporary.begin"]);
        uint64_t n      = std::stoull(properties[which == Section::VTX_FINAL ? "internal.vertices.final.cardinality"
                                                     : "internal.vertices.temporary.cardinality"]);

        m_buffer_size = n;
        m_buffer.reset(new uint64_t[n]);

        VertexLoader loader(m_handle, marker, n);
        loader.load(m_buffer.get(), n);
    }

    bool read_vertex(uint64_t& out_vertex) {
        if (m_position >= m_buffer_size) return false;
        out_vertex = m_buffer[m_position++];
        return true;
    }

private:
    std::fstream m_handle;
    std::unique_ptr<uint64_t[]> m_buffer;
    uint64_t m_position;
    uint64_t m_buffer_size;
};

} // namespace graphlog

/*****************************************************************************
 *                                                                           *
 *  EdgeLoader                                                               *
 *                                                                           *
 *****************************************************************************/

namespace graphlog {
EdgeLoader::EdgeLoader(std::fstream& handle) : m_handle(handle) {
    m_input_stream = new uint8_t[m_input_stream_sz];
}

EdgeLoader::~EdgeLoader(){
    delete[] m_input_stream; m_input_stream = nullptr;
}

uint64_t EdgeLoader::load(uint64_t* array, uint64_t num_edges){
    if(!m_handle.good()) return 0;

    std::streampos handle_pos_start = m_handle.tellg();
    uint64_t num_edges_loaded = 0;
    bool done = false;

    // init the zlib stream
    z_stream z;
    z.zalloc = Z_NULL;
    z.zfree = Z_NULL;
    z.opaque = Z_NULL;
    z.avail_in = 0;
    z.next_in = (unsigned char*) m_input_stream;
    uint64_t output_buffer_sz = num_edges * sizeof(uint64_t) * 3;
    z.avail_out = output_buffer_sz;
    z.next_out = (unsigned char*) array;
    int rc = inflateInit2(&z, -15);
    if(rc != Z_OK) ERROR("Cannot initialise the library zlib");

    do {
        // the input buffer must have been consumed
        assert(z.avail_in == 0);
        uint64_t input_stream_sz = 0;

        // read the content from the input file
        std::streampos handle_pos_last = m_handle.tellg();

        m_handle.read((char*) m_input_stream, m_input_stream_sz);
        input_stream_sz = m_input_stream_sz;
        if(m_handle.eof()){
            m_handle.clear();
            m_handle.seekg(0, ios_base::end);
            input_stream_sz = static_cast<uint64_t>(m_handle.tellg()) - handle_pos_last;
        } else if(m_handle.bad()){ ERROR("Cannot read from the input file"); }

        if(input_stream_sz == 0) break; // EOF, there is nothing to read

        z.next_in = m_input_stream;
        z.avail_in = input_stream_sz;

        COUT_DEBUG("[INPUT EDGES] " << (int) m_input_stream[0] << ":" << (int) m_input_stream[1] << ":" << (int) m_input_stream[2] << ":" << (int) m_input_stream[3] << " z.avail_in: " << z.avail_in);

        // decompress the input
        rc = inflate(&z, Z_NO_FLUSH);
        if(rc != Z_OK && rc != Z_STREAM_END) ERROR("Cannot decompress the input stream: rc: " << rc << ")");

        // there is not enough space to load the whole block in the buffer
        done = z.avail_out == 0 || rc == Z_STREAM_END;

        if(z.avail_out == 0 && rc != Z_STREAM_END){
            m_handle.seekg(handle_pos_start);
        } else if (rc == Z_STREAM_END){
            assert((output_buffer_sz - z.avail_out) % (3 * sizeof(uint64_t)) == 0);
            num_edges_loaded = (output_buffer_sz - z.avail_out) / (3 * sizeof(uint64_t));
            m_handle.seekg(static_cast<int64_t>(handle_pos_last) + (input_stream_sz - z.avail_in), ios_base::beg);
        }
    } while (!done);

    inflateEnd(&z);
    return num_edges_loaded;
}

}

/*****************************************************************************
 *                                                                           *
 *  EdgeBlockReader                                                          *
 *                                                                           *
 *****************************************************************************/

namespace graphlog {

EdgeBlockReader::EdgeBlockReader() : m_ptr_block(), m_position(0), m_num_edges(0) {

}

EdgeBlockReader::EdgeBlockReader(shared_ptr<uint64_t[]> block, uint64_t num_edges) : m_ptr_block(block), m_position(0), m_num_edges(num_edges){

}

EdgeBlockReader::~EdgeBlockReader(){
    /* nop */
}

bool EdgeBlockReader::read_edge(graph::WeightedEdge& edge){
    if(m_position >= m_num_edges){
        return false;
    } else {
        uint64_t* __restrict sources = m_ptr_block.get();
        uint64_t* __restrict destinations = sources + m_num_edges;
        double* __restrict weights = reinterpret_cast<double*>(destinations + m_num_edges);

        edge.m_source = sources[m_position];
        edge.m_destination = destinations[m_position];
        edge.m_weight = weights[m_position];

        m_position++;
        return true;
    }
}

bool EdgeBlockReader::has_next() const {
    return m_position < m_num_edges;
}

} // namespace

/*****************************************************************************
 *                                                                           *
 *  EdgeBlockLoader                                                          *
 *                                                                           *
 *****************************************************************************/
namespace graphlog {

class EdgeBlockLoader {
public:
    EdgeBlockLoader(std::fstream& handle,
                     uint64_t edges_begin_marker,
                     uint64_t edges_per_block,
                     uint64_t total_edges,
                     uint64_t in_buf_sz = (1ull<<20))
        : m_handle(handle),
          m_reader(handle, in_buf_sz),
          m_edges_per_block(edges_per_block),
          m_total_edges(total_edges),
          m_decoded_edges(0)
    {
        m_handle.clear();
        m_handle.seekg(static_cast<std::streamoff>(edges_begin_marker), ios_base::beg);
    }

    // returns empty block when no more edges
    EdgeBlockReader load_next() {
        if (m_decoded_edges >= m_total_edges) {
            return EdgeBlockReader{nullptr, 0};
        }

        uint64_t remaining = m_total_edges - m_decoded_edges;
        uint64_t n_this = (remaining < m_edges_per_block) ? remaining : m_edges_per_block;

        size_t out_bytes = static_cast<size_t>(n_this * 3 * sizeof(uint64_t));

        // allocate buffer for exactly what we expect this member to decode
        auto block = std::shared_ptr<uint64_t[]>(new uint64_t[3 * n_this], std::default_delete<uint64_t[]>());
        m_reader.read_member_exact(reinterpret_cast<uint8_t*>(block.get()), out_bytes);

        m_decoded_edges += n_this;
        return EdgeBlockReader{block, n_this};
    }

private:
    std::fstream& m_handle;
    RawDeflateReader2 m_reader;

    uint64_t m_edges_per_block;
    uint64_t m_total_edges;
    uint64_t m_decoded_edges;
};

} // namespace graphlog


/*****************************************************************************
 *                                                                           *
 *  EdgeReader                                                               *
 *                                                                           *
 *****************************************************************************/

namespace graphlog {

class EdgeReader {
public:
    EdgeReader(const std::string& path, Properties properties)
        : m_handle(path, ios_base::in | ios_base::binary)
    {
        uint64_t edges_begin = std::stoull(properties["internal.edges.begin"]);
        uint64_t edges_block_size = std::stoull(properties["internal.edges.block_size"]); // THIS is edges-per-block in your header
        uint64_t total_edges = std::stoull(properties["internal.edges.final"]);

        m_loader = std::make_unique<EdgeBlockLoader>(
            m_handle, edges_begin, edges_block_size, total_edges
        );
        m_current_block = EdgeBlockReader{nullptr, 0};
    }

    bool read(graph::WeightedEdge& edge) {
        return read_edge(edge);
    }

    bool read_edge(graph::WeightedEdge& edge) {
        while (true) {
            if (m_current_block.has_next()) {
                return m_current_block.read_edge(edge);
            }
            m_current_block = m_loader->load_next();
            if (!m_current_block.has_next()) return false;
        }
    }

private:
    std::fstream m_handle;
    std::unique_ptr<EdgeBlockLoader> m_loader;
    EdgeBlockReader m_current_block;
};

} // namespace graphlog

/*****************************************************************************
 *                                                                           *
 *  RawDeflateReader                                                         *
 *                                                                           *
 *****************************************************************************/

namespace graphlog {

//static void ERROR(const std::string& msg); // assume you already have ERROR macro/function

class RawDeflateReader {
public:
    explicit RawDeflateReader(std::fstream& handle, uint64_t in_buf_sz = (1ull << 20))
        : m_handle(handle), m_inbuf(in_buf_sz) {}

    // Reads ONE raw-DEFLATE member from the current file position (must point to the start of that member).
    // Decompresses into `out` (exactly `expected_out_bytes` bytes).
    // Advances the underlying file position to the end of that member.
    void read_member_exact(uint8_t* out, size_t expected_out_bytes, size_t out_stride_check = 1) {
        if (out == nullptr && expected_out_bytes != 0) ERROR("RawDeflateReader: out is null");
        z_stream z{};
        z.zalloc = Z_NULL;
        z.zfree = Z_NULL;
        z.opaque = Z_NULL;
        z.avail_in = 0;
        z.next_in = nullptr;
        z.avail_out = 0;
        z.next_out = nullptr;

        int rc = inflateInit2(&z, -15); // raw DEFLATE
        if (rc != Z_OK) ERROR("Cannot initialise zlib (inflateInit2)");

        size_t total_written = 0;
        size_t out_left = expected_out_bytes;

        while (true) {
            if (z.avail_in == 0) {
                m_handle.read(reinterpret_cast<char*>(m_inbuf.data()), static_cast<std::streamsize>(m_inbuf.size()));
                std::streamsize got = m_handle.gcount();
                if (got <= 0) {
                    inflateEnd(&z);
                    ERROR("Unexpected EOF while reading raw DEFLATE member");
                }
                z.next_in = m_inbuf.data();
                z.avail_in = static_cast<uInt>(got);
            }

            // set output target to where we still need to write
            z.next_out = out + total_written;
            z.avail_out = static_cast<uInt>(out_left);

            rc = inflate(&z, Z_NO_FLUSH);

            if (rc != Z_OK && rc != Z_STREAM_END) {
                inflateEnd(&z);
                ERROR(std::string("inflate failed: rc=") + std::to_string(rc) + " msg=" + (z.msg ? z.msg : ""));
            }

            size_t produced = (expected_out_bytes - out_left) - total_written;
            // produced calculation above is not ideal if out_left changes; compute directly:
            // out_left before call = previous out_left, after = z.avail_out
            // So rework:
            // We'll do it correctly:
            // But simplest: total_written can be updated like this:
            // size_t consumed_out = (before_out_left - z.avail_out);
            // We'll track before_out_left:
        }

        // unreachable
        inflateEnd(&z);
    }

private:
    std::fstream& m_handle;
    std::vector<uint8_t> m_inbuf;
};

// --- Correct implementation of read_member_exact with correct bookkeeping ---
class RawDeflateReader2 {
public:
    explicit RawDeflateReader2(std::fstream& handle, uint64_t in_buf_sz = (1ull << 20))
        : m_handle(handle), m_inbuf(in_buf_sz) {}

    void read_member_exact(uint8_t* out, size_t expected_out_bytes) {
        z_stream z{};
        z.zalloc = Z_NULL;
        z.zfree = Z_NULL;
        z.opaque = Z_NULL;

        int rc = inflateInit2(&z, -15);
        if (rc != Z_OK) ERROR("Cannot initialise zlib (inflateInit2)");

        size_t total_written = 0;
        size_t out_left = expected_out_bytes;

        while (true) {
            if (z.avail_in == 0) {
                m_handle.read(reinterpret_cast<char*>(m_inbuf.data()), static_cast<std::streamsize>(m_inbuf.size()));
                std::streamsize got = m_handle.gcount();
                if (got <= 0) {
                    inflateEnd(&z);
                    ERROR("Unexpected EOF while reading raw DEFLATE member");
                }
                z.next_in = m_inbuf.data();
                z.avail_in = static_cast<uInt>(got);
                m_last_inbuf_read_size = static_cast<size_t>(got);
            }

            size_t before_out_left = out_left;

            z.next_out = out + total_written;
            z.avail_out = static_cast<uInt>(out_left);

            rc = inflate(&z, Z_NO_FLUSH);

            if (rc != Z_OK && rc != Z_STREAM_END) {
                inflateEnd(&z);
                ERROR(std::string("inflate failed: rc=") + std::to_string(rc) + " msg=" + (z.msg ? z.msg : ""));
            }

            // update written bytes
            size_t produced = before_out_left - z.avail_out;
            total_written += produced;
            out_left -= produced;

            if (total_written == expected_out_bytes && rc == Z_STREAM_END) {
                break;
            }

            if (rc == Z_STREAM_END) {
                if (total_written != expected_out_bytes) {
                    inflateEnd(&z);
                    ERROR("Decoded bytes do not match expected output size for member");
                }
                break;
            }

            if (out_left == 0 && rc != Z_STREAM_END) {
                inflateEnd(&z);
                ERROR("Output buffer exhausted before reaching end of raw DEFLATE member");
            }
        }

        // We must advance the file position to the exact byte after this member.
        // We read from file into m_inbuf only when z.avail_in == 0.
        // After reaching Z_STREAM_END, z.avail_in tells us how many bytes of the last input chunk were NOT consumed.
        // Therefore consumed_from_last_chunk = last_read_size - z.avail_in.
        // At this point, the file position is already at the end of the last-read chunk.
        // So we need to seek backwards by z.avail_in (unconsumed bytes) to land at member boundary.
        // However, in standard iostreams, tellg after reading chunk points after the chunk.
        // So:
        //   file_pos_after_chunk = current tellg
        //   seekg( file_pos_after_chunk - z.avail_in )
        uint64_t file_pos_after_chunk = static_cast<uint64_t>(m_handle.tellg());
        uint64_t unconsumed = static_cast<uint64_t>(z.avail_in);
        uint64_t new_pos = file_pos_after_chunk - unconsumed;
        m_handle.seekg(static_cast<std::streamoff>(new_pos), ios_base::beg);

        inflateEnd(&z);
    }

private:
    std::fstream& m_handle;
    std::vector<uint8_t> m_inbuf;

    size_t m_last_inbuf_read_size = 0;
};

} // namespace graphlog

} // namespace
