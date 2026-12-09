// Copyright 2021-2026 The Connect Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The project site used to be served from here. The repository is archived
// and the WebTransport work continues in connect-wt, so every request, to
// any path, is redirected there.
const destination = "https://github.com/sudorandom/connect-wt";

export default {
  fetch(): Response {
    return Response.redirect(destination, 301);
  },
} satisfies ExportedHandler;
