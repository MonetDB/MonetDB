#[[
# SPDX-License-Identifier: MPL-2.0
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0.  If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
#
# For copyright information, see the file debian/copyright.
#]]

add_library(modules OBJECT)

target_sources(modules
  PRIVATE
  aggr.c aggr.h
  alarm.c
  algebra.c algebra.h
  bat5.c
  batExtensions.c
  batMask.c
  bbp.c
  blob.c
  bond.h
  calc.c batcalc.c
  clients.c clients.h
  groupby.c
  group.c group.h
  heapn.c
  inet-46.c
  inet.c
  inspect.c
  iterator.c
  json.c json.h
  language.c
  mal_io.c
  mal_mapi.c
  manifold.c manifold.h
  manual.c
  mat.c
  mdb.c
  mkey.c
  mmath.c batmmath.c mmath_private.h
  mtime.c mtime.h
  nested.c
  orderidx.c orderidx.h
  pcre.c
  pipeline.c pipeline.h
  pp_aggr.c
  pp_algebra.c
  pp_group.c
  pp_hash.c pp_hash.h
  pp_mat.c pp_mat.h
  pp_slicer.c
  pp_sort.c
  profiler.c
  projectionpath.c
  querylog.c querylog.h
  remote.c remote.h
  sample.c
  str.c batstr.c str.h bigram.h
  streams.c streams.h
  strptime.c
  sysmon.c
  tablet.c tablet.h
  tracer.c
  txtsim.c
  url.c
  uuid.c
  vss.c
  xml.c batxml.c xml.h
  PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/bat5.h)

target_include_directories(modules
  PRIVATE
  $<TARGET_PROPERTY:mal,INTERFACE_INCLUDE_DIRECTORIES>
  $<TARGET_PROPERTY:mapi,INTERFACE_INCLUDE_DIRECTORIES>
  $<TARGET_PROPERTY:optimizer,INTERFACE_INCLUDE_DIRECTORIES>
  $<$<BOOL:${LibXml2_FOUND}>:$<TARGET_PROPERTY:LibXml2::LibXml2,INTERFACE_INCLUDE_DIRECTORIES>>
  PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<INSTALL_INTERFACE:${INCLUDEDIR}/monetdb>)

target_compile_definitions(modules
  PRIVATE
  LIBMONETDB5)

target_link_libraries(modules
  PRIVATE
  mutils
  $<$<BOOL:${LibXml2_FOUND}>:LibXml2::LibXml2>
  $<$<BOOL:${PCRE_FOUND}>:PCRE::PCRE>
  $<$<BOOL:${Iconv_FOUND}>:Iconv::Iconv>
  mapi
  stream
  monetdb_config_header
  bat
  mutils)

set_target_properties(modules
  PROPERTIES
  POSITION_INDEPENDENT_CODE ON
  PUBLIC_HEADER ${CMAKE_CURRENT_SOURCE_DIR}/bat5.h)

if(MONETDB_STATIC)
  add_library(microbenchmark STATIC)
else()
  add_library(microbenchmark MODULE)
endif()

target_sources(microbenchmark
  PRIVATE
  microbenchmark.c
  PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/bat5.h)

target_include_directories(microbenchmark
  PRIVATE
  $<TARGET_PROPERTY:mal,INTERFACE_INCLUDE_DIRECTORIES>
  PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
  $<INSTALL_INTERFACE:${INCLUDEDIR}/monetdb>)

target_link_libraries(microbenchmark
  PRIVATE
  monetdb_config_header
  bat
  monetdb5)

set_target_properties(microbenchmark
  PROPERTIES
  OUTPUT_NAME _microbenchmark)

install(TARGETS
  microbenchmark
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/monetdb5-${MONETDB_VERSION}
  COMPONENT microbenchmark)

if(WIN32)
  install(FILES
    $<TARGET_PDB_FILE:microbenchmark>
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/monetdb5-${MONETDB_VERSION}
    OPTIONAL)
endif()
